"""Cleaning the raw EAGLE-I outage records and reference tables.

Raw EAGLE-I files are one row per county per 15-minute collection run, only
for counties with at least one customer out. Problems handled here:

  * column names differ between years (`sum` vs `customers_out`, optional
    `total_customers` in newer files);
  * FIPS codes lose their leading zero when a tool reads them as integers;
  * duplicate (county, run) rows;
  * negative or implausibly large counts (more customers out than exist);
  * national collection gaps: hours where the scraper did not run at all
    look exactly like "no outages" unless they are detected and dropped;
  * UTC timestamps, while crews and weather work in local days.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import PipelineConfig

RUNS_PER_DAY = 96  # 15-minute runs


# --------------------------------------------------------------------------
# Generic helpers
# --------------------------------------------------------------------------
def normalize_columns(df: DataFrame) -> DataFrame:
    """Lower-case, strip and snake_case every column name."""
    for c in df.columns:
        clean = c.strip().lower().replace(" ", "_").replace("-", "_")
        if clean != c:
            df = df.withColumnRenamed(c, clean)
    return df


def pick(df: DataFrame, candidates: list[str], what: str) -> str:
    for c in candidates:
        if c in df.columns:
            return c
    raise ValueError(f"No column for {what}: looked for {candidates}, found {df.columns}")


def num(name: str) -> F.Column:
    """Text -> double that yields NULL on bad input instead of failing.

    Databricks serverless (and Spark 4) run with ANSI SQL on, where a plain
    CAST of a malformed string raises an error and kills the job.
    """
    return F.expr(f"try_cast(trim(`{name}`) AS DOUBLE)")


def ts(name: str, fmt: str | None = None) -> F.Column:
    """Text -> timestamp, NULL on bad input (ANSI-safe)."""
    return F.expr(f"try_to_timestamp(`{name}`, '{fmt}')" if fmt else f"try_to_timestamp(`{name}`)")


def fips5(col) -> F.Column:
    """Zero-pad a county FIPS code to 5 characters ('1001' -> '01001')."""
    digits = F.regexp_replace(F.trim(col.cast("string")), r"\.0$", "")
    return F.lpad(digits, 5, "0")


# --------------------------------------------------------------------------
# Reference tables
# --------------------------------------------------------------------------
def load_counties(spark: SparkSession, cfg: PipelineConfig) -> DataFrame:
    """County centroid, land area and modeled customer count.

    Joins the Census gazetteer (location, area) with EAGLE-I's MCC.csv
    (modeled customers per county, 2022).
    """
    gaz = (
        spark.read.option("header", True).option("sep", "\t")
        .csv(cfg.raw_gazetteer + "/counties.txt")
    )
    gaz = normalize_columns(gaz)
    gaz = gaz.select(
        fips5(F.col("geoid")).alias("fips"),
        F.col("usps").alias("state_abbr"),
        F.trim(F.col("name")).alias("county_name"),
        num("aland_sqmi").alias("land_sqmi"),
        num("intptlat").alias("lat"),
        num("intptlong").alias("lon"),
    )

    mcc = normalize_columns(spark.read.option("header", True).csv(cfg.raw_eaglei + "/MCC.csv"))
    fcol = next(c for c in mcc.columns if "fips" in c)
    ccol = next(c for c in mcc.columns if "customer" in c)
    mcc = mcc.select(fips5(F.col(fcol)).alias("fips"), num(ccol).alias("customers"))

    counties = (
        gaz.join(mcc, "fips", "left")
        .withColumn("customer_density",
                    F.when(F.col("land_sqmi") > 0, F.col("customers") / F.col("land_sqmi")))
        # Approximate local standard time from longitude (15 degrees per hour).
        # Good enough to assign quarter-hour runs to the right local day.
        .withColumn("utc_offset_h", F.round(F.col("lon") / 15.0).cast("int"))
    )
    return counties


# --------------------------------------------------------------------------
# Outages
# --------------------------------------------------------------------------
def read_raw_outages(spark: SparkSession, cfg: PipelineConfig) -> DataFrame:
    """Every configured year as delivered: all columns text, plus lineage.

    Years differ in their columns, so frames are unioned by name with missing
    columns allowed. This is the bronze layer on Databricks.
    """
    frames = []
    for year in cfg.years:
        path = f"{cfg.raw_eaglei}/eaglei_outages_{year}.csv"
        df = normalize_columns(spark.read.option("header", True).csv(path))
        frames.append(df.withColumn("source_year", F.lit(year))
                      .withColumn("source_file", F.col("_metadata.file_path"))
                      .withColumn("ingested_at", F.current_timestamp()))
    raw = frames[0]
    for f in frames[1:]:
        raw = raw.unionByName(f, allowMissingColumns=True)
    return raw


def standardize_outages(raw: DataFrame) -> DataFrame:
    """Map the year-specific column names onto one schema with typed values."""
    out_cols = [c for c in ("customers_out", "sum", "customers_out_sum") if c in raw.columns]
    ts_col = pick(raw, ["run_start_time", "timestamp", "run_time"], "timestamp")
    fips_col = pick(raw, ["fips_code", "fips", "county_fips"], "FIPS")
    if not out_cols:
        raise ValueError(f"No customers-out column in {raw.columns}")
    return raw.select(
        fips5(F.col(fips_col)).alias("fips"),
        F.coalesce(*[num(c) for c in out_cols]).alias("customers_out"),
        ts(ts_col).alias("run_ts_utc"),
        F.col("source_year"),
    )


def clean_outages(raw: DataFrame, counties: DataFrame, cfg: PipelineConfig):
    """Return (clean 15-minute table, data-quality summary rows)."""
    total = raw.groupBy("source_year").agg(F.count("*").alias("rows_raw"))

    df = raw.filter(F.col("run_ts_utc").isNotNull() & F.col("fips").rlike(r"^\d{5}$"))
    df = df.filter(F.col("customers_out").isNotNull() & (F.col("customers_out") >= 0))
    after_parse = df.groupBy("source_year").agg(F.count("*").alias("rows_valid"))

    # Duplicate (county, run) rows: keep the largest reading.
    df = df.groupBy("fips", "run_ts_utc", "source_year").agg(F.max("customers_out").alias("customers_out"))
    after_dedup = df.groupBy("source_year").agg(F.count("*").alias("rows_dedup"))

    # Implausible readings: more customers out than the county has.
    df = df.join(F.broadcast(counties.select("fips", "customers", "utc_offset_h")), "fips", "left")
    implausible = (F.col("customers").isNotNull()
                   & (F.col("customers_out") > F.col("customers") * cfg.max_out_ratio))
    flagged = df.withColumn("implausible", implausible)
    n_implausible = flagged.groupBy("source_year").agg(
        F.sum(F.col("implausible").cast("int")).alias("rows_implausible"),
        F.sum(F.col("customers").isNull().cast("int")).alias("rows_unknown_county"),
    )
    df = flagged.filter(~F.col("implausible") & F.col("customers").isNotNull())

    # Local time and the 15-minute slot the run belongs to.
    df = (
        df.withColumn("run_ts_local", F.col("run_ts_utc") + F.expr("make_interval(0,0,0,0,utc_offset_h,0,0)"))
        .withColumn("local_date", F.to_date("run_ts_local"))
        .withColumn("year", F.year("local_date"))
        .select("fips", "run_ts_utc", "local_date", "year", "customers_out")
    )

    dq = (total.join(after_parse, "source_year", "left")
          .join(after_dedup, "source_year", "left")
          .join(n_implausible, "source_year", "left")
          .withColumnRenamed("source_year", "year"))
    return df, dq


def collection_gaps(clean15: DataFrame, cfg: PipelineConfig) -> DataFrame:
    """Dates (UTC) when too few runs exist anywhere in the country.

    Every run normally reports *some* county with an outage, so a run that is
    missing nationally means the collector was down, not that the grid was
    perfect.
    """
    runs = (clean15.select(F.to_date("run_ts_utc").alias("utc_date"), "run_ts_utc").distinct()
            .groupBy("utc_date").agg(F.count("*").alias("n_runs")))
    return (runs.withColumn("run_share", F.col("n_runs") / F.lit(RUNS_PER_DAY))
            .withColumn("is_gap", F.col("run_share") < cfg.min_run_share))


def daily_outages(clean15: DataFrame, gaps: DataFrame) -> DataFrame:
    """County x local-day outage summary.

    customer_hours: sum over runs of customers_out * 0.25 h.
    peak_out: the largest simultaneous count seen that day.
    """
    gap_dates = gaps.filter("is_gap").select(F.col("utc_date").alias("local_date")).withColumn("gap", F.lit(True))
    daily = (
        clean15.groupBy("fips", "local_date", "year")
        .agg(F.max("customers_out").alias("peak_out"),
             (F.sum("customers_out") * 0.25).alias("customer_hours"),
             F.count("*").alias("n_runs_with_outage"))
    )
    # Dates within a day of a national gap are unreliable either way.
    return (daily.join(F.broadcast(gap_dates), "local_date", "left")
            .withColumn("in_gap", F.coalesce("gap", F.lit(False))).drop("gap"))


def county_first_seen(clean15: DataFrame) -> DataFrame:
    """First local date each county appears: coverage starts there.

    Before that date a county is not monitored, so "no rows" means "unknown",
    not "no outage". After it, a missing day is a genuine zero.
    """
    return clean15.groupBy("fips").agg(F.min("local_date").alias("first_seen"))

