"""Table registration path used on Glue, exercised with Spark's local catalog."""
from outage_forecast.config import PipelineConfig
from outage_forecast.spark_utils import write_table


def test_write_table_registers_partitioned_table(spark, tmp_path):
    cfg = PipelineConfig(data_root=str(tmp_path), catalog_db="default")
    df = spark.createDataFrame([(1, 2020), (2, 2021)], "v int, year int")
    write_table(df, cfg, "t_demo", ["year"])
    assert spark.sql("SELECT SUM(v) FROM default.t_demo WHERE year = 2021").first()[0] == 2
