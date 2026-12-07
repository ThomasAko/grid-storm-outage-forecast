"""County-day modelling table.

Decision supported: at about 1:30-2 pm Central on day d-1, when the 18Z HRRR
run is published, a regional operations team decides where to pre-stage
line crews for day d.

Information available at that moment, and therefore allowed as features:
  * the HRRR forecast for day d (real archived forecasts, not observations);
  * observed weather up to the end of day d-2 (GHCN-Daily), e.g. how wet the
    ground already is, which makes trees fall more easily;
  * outages up to the end of day d-2 (complete days only);
  * static facts about the county (customers, density, location) and season;
  * county history encodings learned from the training years only (added at
    training time, see model.py, so case-study retraining can exclude a year).

Targets for day d:
  * severity: 0-4, from the peak number of customers out at the same time
    (thresholds in config.severity_thresholds);
  * customer_hours: total customer-hours of interruption.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import functions as F

from .config import PipelineConfig
from .hrrr import OUTPUT_COLUMNS as HRRR_COLUMNS

FORECAST_FEATURES = [c for c in HRRR_COLUMNS if c != "fc_hours"]
OBSERVED_FEATURES = ["obs_prcp_7d_lag2", "obs_prcp_30d_lag2", "obs_snow_depth_lag2"]
OUTAGE_HISTORY_FEATURES = ["out_share_lag2", "cust_hours_7d_lag2", "minor_days_30d_lag2"]
STATIC_FEATURES = ["log_customers", "log_density", "lat", "lon"]
CALENDAR_FEATURES = ["month", "doy_sin", "doy_cos"]
BASE_FEATURES = (FORECAST_FEATURES + OBSERVED_FEATURES + OUTAGE_HISTORY_FEATURES
                 + STATIC_FEATURES + CALENDAR_FEATURES)

MISSING = -1.0  # Spark tree models do not accept NaN; -1 is outside every feature's range


def county_day_panel(counties: DataFrame, first_seen: DataFrame, gaps: DataFrame,
                     cfg: PipelineConfig) -> DataFrame:
    """Every monitored county x every usable date from cfg.start_date."""
    end = f"{max(cfg.years)}-12-31"
    dates = counties.sparkSession.sql(
        f"SELECT explode(sequence(to_date('{cfg.start_date}'), to_date('{end}'), interval 1 day)) AS local_date")
    bad = gaps.filter("is_gap").select(F.col("utc_date").alias("local_date"))
    dates = dates.join(F.broadcast(bad), "local_date", "left_anti")
    c = counties.join(first_seen, "fips").filter(F.col("customers") > 0)
    return (c.crossJoin(F.broadcast(dates))
            .filter(F.col("local_date") >= F.col("first_seen"))
            .drop("first_seen"))


def severity_col(peak: str, thresholds) -> F.Column:
    sev = F.lit(0)
    for k, t in enumerate(thresholds, start=1):
        sev = F.when(F.col(peak) >= float(t), F.lit(k)).otherwise(sev)
    return sev


def build_features(panel: DataFrame, daily: DataFrame, observed: DataFrame, forecast: DataFrame,
                   cfg: PipelineConfig) -> DataFrame:
    d = (panel.join(daily.select("fips", "local_date", "peak_out", "customer_hours", "in_gap"),
                    ["fips", "local_date"], "left")
         .filter(~F.coalesce(F.col("in_gap"), F.lit(False))).drop("in_gap")
         .fillna({"peak_out": 0.0, "customer_hours": 0.0}))
    d = (d.withColumn("severity", severity_col("peak_out", cfg.severity_thresholds))
         .withColumn("year", F.year("local_date")))

    fc = forecast.withColumnRenamed("date", "local_date").select("fips", "local_date", *HRRR_COLUMNS)
    d = d.join(fc, ["fips", "local_date"], "left")
    obs = observed.withColumnRenamed("date", "local_date").select(
        "fips", "local_date", "prcp_mean_mm", "snow_depth_max_mm")
    d = d.join(obs, ["fips", "local_date"], "left")

    d = d.withColumn("day_num", F.datediff("local_date", F.lit("1970-01-01")))
    rng = lambda a, b: Window.partitionBy("fips").orderBy("day_num").rangeBetween(a, b)  # noqa: E731
    d = (d
         .withColumn("obs_prcp_7d_lag2", F.sum("prcp_mean_mm").over(rng(-8, -2)))
         .withColumn("obs_prcp_30d_lag2", F.sum("prcp_mean_mm").over(rng(-31, -2)))
         .withColumn("obs_snow_depth_lag2", F.max("snow_depth_max_mm").over(rng(-2, -2)))
         .withColumn("out_share_lag2", F.max("peak_out").over(rng(-2, -2)) / F.col("customers"))
         .withColumn("cust_hours_7d_lag2", F.sum("customer_hours").over(rng(-8, -2)) / F.col("customers"))
         .withColumn("minor_days_30d_lag2",
                     F.sum((F.col("severity") >= 1).cast("int")).over(rng(-31, -2)))
         .withColumn("log_customers", F.log1p("customers"))
         .withColumn("log_density", F.log1p("customer_density"))
         .withColumn("month", F.month("local_date"))
         .withColumn("doy_sin", F.sin(2 * 3.14159265 * F.dayofyear("local_date") / 365.25))
         .withColumn("doy_cos", F.cos(2 * 3.14159265 * F.dayofyear("local_date") / 365.25)))

    d = d.withColumn("split", split_col(cfg))
    d = d.withColumn("has_forecast", F.col("fc_hours").isNotNull())
    keep = ["fips", "state_abbr", "county_name", "local_date", "year", "split", "customers",
            "peak_out", "customer_hours", "severity", "has_forecast"]
    # All features as double: one consistent model signature for MLflow.
    feats = [F.coalesce(F.col(c).cast("double"), F.lit(MISSING)).alias(c) for c in BASE_FEATURES]
    return d.select(*keep, *feats)


def split_col(cfg: PipelineConfig) -> F.Column:
    if cfg.test_start:  # date-based split
        test = F.col("local_date") >= F.lit(cfg.test_start).cast("date")
        valid = F.col("local_date") >= F.lit(cfg.valid_start or cfg.test_start).cast("date")
        return F.when(test, "test").when(valid, "valid").otherwise("train")
    return (F.when(F.col("year") <= cfg.train_end_year, "train")
            .when(F.col("year").isin(list(cfg.valid_years)), "valid")
            .when(F.col("year").isin(list(cfg.test_years)), "test")
            .otherwise("unused"))

