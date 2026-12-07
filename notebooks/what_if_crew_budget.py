# Databricks notebook source
# MAGIC %md
# MAGIC # What if: crew allocation under your own assumptions
# MAGIC
# MAGIC Re-runs the crew optimiser on the scored county-days in `gold.predictions`
# MAGIC with the budget and costs entered in the widgets above. No retraining.
# MAGIC The wind-rule threshold is re-tuned on the validation year under the same
# MAGIC assumptions, so the comparison stays fair. Results are for the test years.

# COMMAND ----------

# MAGIC %pip install /Volumes/workspace/dev_athomistique_storm_outage_bronze/landing/artifacts/outage_forecast-1.0.2-py3-none-any.whl
# MAGIC # ^ adjust to your bronze schema / volume (the wheel uploaded by scripts/db_upload_wheel.sh)

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("gold_schema", "storm_outage_gold")
dbutils.widgets.text("crews_per_division", "100")
dbutils.widgets.text("crew_cost_per_day", "15000")
dbutils.widgets.text("value_per_customer_hour", "10")
dbutils.widgets.text("max_speedup", "0.30")
dbutils.widgets.text("ch_avoided_per_crew", "5000")

# COMMAND ----------

import functools

from outage_forecast import allocate  # noqa: E402
from outage_forecast.divisions import STATE_TO_DIVISION  # noqa: E402
from outage_forecast.pipeline import DAILY_SCHEMA, _group_policies, _ship_code_to_workers, summarize_policies  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

w = dbutils.widgets.get
sc = allocate.Scenario(0, int(w("crews_per_division")), float(w("crew_cost_per_day")),
                       float(w("value_per_customer_hour")), float(w("max_speedup")),
                       float(w("ch_avoided_per_crew")))
_ship_code_to_workers()
div = spark.createDataFrame(list(STATE_TO_DIVISION.items()), "st string, division string")
preds = (spark.table(f"{w('catalog')}.{w('gold_schema')}.predictions")
         .filter(F.col("split").isin("valid", "test") & F.col("has_forecast"))
         .withColumn("st", F.substring("fips", 1, 2)).join(F.broadcast(div), "st"))
factors = {r["score"]: r["factor"] for r in
           spark.table(f"{w('catalog')}.{w('gold_schema')}.allocation_calibration").collect()}
preds = (preds.withColumn("expected_ch", F.col("expected_ch") * factors.get("expected_ch", 1.0))
         .withColumn("ch_if_event", F.col("ch_if_event") * factors.get("expected_ch", 1.0))
         .withColumn("clim_ch", F.col("clim_ch") * factors.get("clim_ch", 1.0)))
daily = preds.groupBy("division", "local_date", "split").applyInPandas(
    functools.partial(_group_policies, scenarios=[sc]), DAILY_SCHEMA)
totals = (daily.groupBy("scenario_id", "split", "policy", "wind_threshold")
          .agg(*[F.sum(c).alias(c) for c in ("crews_used", "avoided_ch", "benefit_usd", "cost_usd", "net_usd")])
          .toPandas())
result = summarize_policies(totals)
display(result[result.split == "test"].sort_values("net_usd", ascending=False))
