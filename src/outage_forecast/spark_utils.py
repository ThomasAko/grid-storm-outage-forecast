"""Shared Spark plumbing: session, job arguments, table read/write.

The same step code runs on three platforms:

  * local      - `python jobs/run_step.py ...`, parquet folders on disk;
  * AWS Glue   - parquet on S3, registered in the Glue Data Catalog (Athena);
  * Databricks - serverless jobs over Spark Connect, Delta tables in Unity
                 Catalog organised as bronze / silver / gold schemas.

Only this module knows the difference; the cleaning, feature and model code
just calls `write_table` / `read_table`.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys

from pyspark.sql import DataFrame, SparkSession

from .config import PipelineConfig, env_args

LOG = logging.getLogger("outage_forecast")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

KNOWN_ARGS = ["step", *PipelineConfig.arg_names()]

# Medallion layer of every table (used for Unity Catalog schemas).
LAYERS = {
    "eaglei_raw": "bronze",
    "counties": "silver", "outages_15min": "silver", "outages_daily": "silver",
    "collection_gaps": "silver", "county_coverage": "silver", "data_quality": "silver",
    "county_stations": "silver", "weather_daily": "silver", "hrrr_daily": "silver",
    "features": "gold", "predictions": "gold", "county_encodings": "gold", "model_metrics": "gold",
    "severity_confusion": "gold", "feature_importance": "gold",
    "allocation_scenarios": "gold", "allocation_calibration": "gold", "allocation_daily": "gold", "allocation_summary": "gold",
    "allocation_county": "gold", "event_summary": "gold", "event_county": "gold",
}

# Liquid clustering keys for Delta tables (Databricks' replacement for
# hive-style partitioning on tables below the terabyte range).
CLUSTER_KEYS = {
    "eaglei_raw": ["source_year"],
    "outages_15min": ["local_date", "fips"],
    "outages_daily": ["local_date", "fips"],
    "weather_daily": ["date", "fips"],
    "hrrr_daily": ["date", "fips"],
    "features": ["local_date", "fips"],
    "predictions": ["local_date", "state_abbr"],
    "allocation_daily": ["scenario_id", "local_date"],
    "allocation_county": ["local_date", "fips"],
    "event_county": ["event", "local_date"],
}

TABLE_COMMENTS = {
    "eaglei_raw": "Bronze: EAGLE-I county outage records as delivered (all columns as text) with source file and ingest time.",
    "counties": "Silver: county centroid, land area and modeled electricity customers (Census gazetteer + EAGLE-I MCC).",
    "outages_15min": "Silver: cleaned 15-minute county outage counts; duplicates, negatives and impossible counts removed; local date added.",
    "outages_daily": "Silver: county x local-day peak customers out and customer-hours.",
    "collection_gaps": "Silver: share of the 96 daily collection runs present nationally; is_gap marks dates dropped from modelling.",
    "county_coverage": "Silver: first date each county appears in EAGLE-I (start of monitoring).",
    "data_quality": "Silver: rows removed at each cleaning step, per year.",
    "county_stations": "Silver: county to GHCN weather station links within the search radius.",
    "weather_daily": "Silver: observed county x day weather from GHCN-Daily stations (SI units).",
    "hrrr_daily": "Silver: NOAA HRRR day-ahead forecast (18Z run of the day before, hours 12-36) summarised per county and local day.",
    "features": "Gold: county x day modelling table: forecast and history features, severity level, customer-hours, split.",
    "predictions": "Gold: per county-day probability of each severity level and expected customer-hours, with actuals and baseline scores.",
    "county_encodings": "Gold: county outage-history encodings learned from the training years.",
    "model_metrics": "Gold: model and baseline metrics per split (PR-AUC per severity level, customer-hours error and capture).",
    "severity_confusion": "Gold: test-period predicted vs actual severity level counts.",
    "feature_importance": "Gold: gradient-boosted tree feature importances per model component.",
    "allocation_scenarios": "Gold: crew budget and cost assumptions (illustrative) for each allocation scenario.",
    "allocation_calibration": "Gold: factors that scale forecast customer-hours to match actual totals in the validation year.",
    "allocation_daily": "Gold: realized value of each crew-allocation policy per division-day and scenario.",
    "allocation_summary": "Gold: net value per policy and scenario; wind-rule threshold tuned on validation.",
    "allocation_county": "Gold: recommended crews per county-day (default scenario) for the model, wind rule and perfect foresight.",
    "event_summary": "Gold: named-storm case studies: forecast accuracy and allocation value per policy.",
    "event_county": "Gold: named-storm case studies at county-day level, for maps.",
}

# Delta CHECK constraints: the table refuses future writes that break them.
CONSTRAINTS = {
    "outages_15min": {"customers_out_nonneg": "customers_out >= 0",
                      "fips_5_digits": "length(fips) = 5"},
    "outages_daily": {"peak_nonneg": "peak_out >= 0", "hours_nonneg": "customer_hours >= 0"},
    "predictions": {"probability_range": "p_ge1 IS NULL OR (p_ge1 BETWEEN 0 AND 1)",
                    "expected_ch_nonneg": "expected_ch IS NULL OR expected_ch >= 0"},
    "allocation_county": {"crews_nonneg": "crews_model >= 0 AND crews_wind_rule >= 0 AND crews_perfect >= 0"},
}


# --------------------------------------------------------------------------
# Arguments and config
# --------------------------------------------------------------------------
def parse_job_args(argv: list[str] | None = None) -> dict:
    """Read --key value arguments (Glue, Databricks and local all use them)."""
    argv = list(sys.argv if argv is None else argv)
    try:  # inside Glue
        from awsglue.utils import getResolvedOptions  # type: ignore

        present = [k for k in KNOWN_ARGS if f"--{k}" in argv]
        args = getResolvedOptions(argv, present) if present else {}
    except ImportError:
        parser = argparse.ArgumentParser()
        for k in KNOWN_ARGS:
            parser.add_argument(f"--{k}")
        ns, _ = parser.parse_known_args(argv[1:])
        args = {k: v for k, v in vars(ns).items() if v is not None}
    return {**env_args(), **args}


def get_config(argv: list[str] | None = None) -> PipelineConfig:
    cfg = PipelineConfig.from_args(parse_job_args(argv))
    LOG.info("config: data_root=%s storage=%s years=%s", cfg.data_root, storage_mode(cfg), cfg.years)
    return cfg


def storage_mode(cfg: PipelineConfig) -> str:
    if cfg.uc_catalog:
        return "unity_catalog"
    if cfg.catalog_db:
        return "glue_catalog"
    return "parquet"


# --------------------------------------------------------------------------
# Spark session
# --------------------------------------------------------------------------
def on_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def on_glue() -> bool:
    try:
        import awsglue  # type: ignore  # noqa: F401

        return True
    except ImportError:
        return False


def get_spark(app: str) -> SparkSession:
    if on_databricks():
        # Serverless: the platform provides a Spark Connect session.
        spark = SparkSession.builder.getOrCreate()
    elif on_glue():
        spark = SparkSession.builder.appName(app).getOrCreate()
    elif os.environ.get("OF_SPARK_REMOTE"):
        # Local Spark Connect: mimics Databricks serverless (Connect API, ANSI SQL).
        spark = SparkSession.builder.remote(os.environ["OF_SPARK_REMOTE"]).getOrCreate()
    else:
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)   # workers use this interpreter
        # Arrow (pandas UDFs) on Java 17+ needs these module openings.
        jvm = "--add-opens=java.base/java.nio=ALL-UNNAMED -Dio.netty.tryReflectionSetAccessible=true"
        spark = (SparkSession.builder.appName(app).master("local[*]")
                 .config("spark.driver.extraJavaOptions", jvm)
                 .config("spark.executor.extraJavaOptions", jvm)
                 .config("spark.driver.memory", "4g")
                 .config("spark.sql.shuffle.partitions", "16")
                 .config("spark.ui.enabled", "false")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("WARN")
    _try(lambda: spark.conf.set("spark.sql.session.timeZone", "UTC"))
    return spark


def cache(df: DataFrame) -> DataFrame:
    """Cache where the platform allows it (older serverless versions do not)."""
    try:
        return df.cache()
    except Exception:  # noqa: BLE001
        return df


def uncache(df: DataFrame) -> None:
    _try(df.unpersist)


def _try(fn):
    try:
        return fn()
    except Exception:  # noqa: BLE001
        return None


# --------------------------------------------------------------------------
# Tables
# --------------------------------------------------------------------------
def table_name(cfg: PipelineConfig, name: str) -> str:
    """Fully qualified table name for catalog modes."""
    if cfg.uc_catalog:
        schema = {"bronze": cfg.bronze_schema, "silver": cfg.silver_schema,
                  "gold": cfg.gold_schema}[LAYERS[name]]
        return f"{cfg.uc_catalog}.{schema}.{name}"
    return f"{cfg.catalog_db}.{name}"


def write_table(df: DataFrame, cfg: PipelineConfig, name: str,
                partition_by: list[str] | None = None, mode: str = "overwrite") -> None:
    storage = storage_mode(cfg)
    if storage == "unity_catalog":
        _write_uc(df, cfg, name, mode)
        return
    path = cfg.curated(name)
    writer = df.write.mode(mode).format("parquet")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)
    if storage == "glue_catalog":
        # External table over the parquet folder so Athena sees it.
        spark = df.sparkSession
        full = table_name(cfg, name)
        spark.sql(f"DROP TABLE IF EXISTS {full}")
        spark.catalog.createTable(full, path=path, source="parquet")
        if partition_by:
            spark.sql(f"ALTER TABLE {full} RECOVER PARTITIONS")
    LOG.info("wrote %s -> %s", name, path)


def _write_uc(df: DataFrame, cfg: PipelineConfig, name: str, mode: str = "overwrite") -> None:
    full = table_name(cfg, name)
    spark = df.sparkSession
    writer = df.write.mode(mode).format(cfg.table_format)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
        keys = CLUSTER_KEYS.get(name)
        if keys and cfg.table_format == "delta":
            writer = writer.clusterBy(*keys)
    writer.saveAsTable(full)
    if cfg.table_format == "delta" and mode == "overwrite":
        comment = TABLE_COMMENTS.get(name, "").replace("'", "''")
        if comment:
            spark.sql(f"COMMENT ON TABLE {full} IS '{comment}'")
        for cname, expr in CONSTRAINTS.get(name, {}).items():
            spark.sql(f"ALTER TABLE {full} DROP CONSTRAINT IF EXISTS {cname}")
            spark.sql(f"ALTER TABLE {full} ADD CONSTRAINT {cname} CHECK ({expr})")
    LOG.info("wrote table %s", full)


def table_exists(spark: SparkSession, cfg: PipelineConfig, name: str) -> bool:
    try:
        read_table(spark, cfg, name).limit(1).collect()
        return True
    except Exception:  # noqa: BLE001
        return False


def read_table(spark: SparkSession, cfg: PipelineConfig, name: str) -> DataFrame:
    if cfg.uc_catalog:
        return spark.table(table_name(cfg, name))
    return spark.read.parquet(cfg.curated(name))
