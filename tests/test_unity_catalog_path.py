"""The Databricks code path, run locally over Spark Connect.

Runs every step in one Spark Connect session with `uc_catalog` set, so tables
are written with saveAsTable into catalog.schema.table names (bronze / silver
/ gold), MLflow logs and registers the model, and the analysis SQL is
published as views. Delta and Unity Catalog themselves are not available
locally: the session's built-in catalog and parquet stand in for them.

Needs PySpark >= 4.0 with Spark Connect and MLflow:
    OF_SPARK_REMOTE=local[2] pytest -m connect
"""
import os
import subprocess
import sys

import pytest

HERE = os.path.dirname(__file__)


@pytest.mark.connect
def test_databricks_path_end_to_end(tmp_path):
    if not os.environ.get("OF_SPARK_REMOTE"):
        pytest.skip("set OF_SPARK_REMOTE=local[2] (needs pyspark[connect] >= 4.0)")
    import mlflow

    from outage_forecast.config import PipelineConfig
    from outage_forecast.pipeline import STEPS
    from outage_forecast.spark_utils import get_spark

    data = str(tmp_path / "syn")
    subprocess.run([sys.executable, os.path.join(HERE, "make_fixtures.py"), data, "2017", "2019", "12", "14"],
                   check=True)
    events = open(os.path.join(data, "events.txt")).read().strip()
    mlflow.set_tracking_uri(f"sqlite:///{tmp_path}/mlflow.db")

    spark = get_spark("uc-test")
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"   # same dialect as serverless
    for schema in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS spark_catalog.{schema} LOCATION '{tmp_path}/wh/{schema}'")

    cfg = PipelineConfig(data_root=data, years=(2017, 2018, 2019), start_date="2017-01-01", train_end_year=2017,
                         valid_years=(2018,), test_years=(2019,), gbt_max_iter=10, hrrr_last_fh=14,
                         hrrr_base=os.path.join(data, "hrrr"), hrrr_partitions=4, events=events,
                         uc_catalog="spark_catalog", table_format="parquet", mlflow="on")
    cfg.ghcn_by_year = f"{data}/raw/ghcn/by_year"
    cfg.ghcn_stations = f"{data}/raw/ghcn/ghcnd-stations.txt"
    for step in ("clean_outages", "build_weather", "build_forecasts", "build_features", "train_model",
                 "allocate_crews", "case_studies", "publish"):
        STEPS[step](cfg, spark)

    assert spark.table("spark_catalog.bronze.eaglei_raw").count() > 0
    assert "source_file" in spark.table("spark_catalog.bronze.eaglei_raw").columns
    assert spark.table("spark_catalog.gold.predictions").count() > 0
    views = {r[1] for r in spark.sql("SHOW VIEWS IN spark_catalog.gold").collect()}
    assert {"v_08_crew_allocation_value", "v_10_named_storms"} <= views
    assert spark.table("spark_catalog.gold.v_08_crew_allocation_value").count() >= 5
    assert spark.table("spark_catalog.silver.hrrr_daily").count() > 0

    client = mlflow.MlflowClient()
    for component in ("ge1", "ge2", "ge3", "ge4", "ch"):
        mv = client.get_model_version_by_alias(f"spark_catalog.gold.storm_outage_{component}", "champion")
        assert str(mv.version) == "1"
