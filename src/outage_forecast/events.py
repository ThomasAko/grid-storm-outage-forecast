"""Named-storm case studies: Ida (2021), Ian (2022), Beryl, Helene, Milton (2024).

For each storm the question a client asks is: "if you had used this the day
before, where would the crews have gone, and how would that have compared
with what we did (the wind rule) and with hindsight?"

Out-of-sample discipline: storms in the test years (2023-2024) are scored by
the main model, which never saw them. Storms in the training or validation
years (Ida, Ian) are scored by a model retrained without that year
(leave-one-year-out; test years stay excluded), including the county
history encodings, so the storm itself never informs its own forecast.

Crews are allocated over the whole Census division(s) the storm touched,
with the same daily budget and cost assumptions as the main evaluation.

Outputs
  event_summary  long table: event, policy/model, metric, value
  event_county   county-day detail for maps (actual vs predicted, crews by policy)
"""
from __future__ import annotations

import functools

import pandas as pd
from pyspark.sql import functions as F

from . import allocate, model
from .config import PipelineConfig
from .divisions import STATE_TO_DIVISION
from .spark_utils import LOG, cache, read_table, write_table

TOP_N = 20


def _alloc_group(pdf, sc, threshold):
    res = allocate.allocations(pdf, sc, threshold)
    res["division"] = pdf["division"].iloc[0]
    return allocate.plain_strings(
        res[["division", "fips", "local_date", "crews_model", "crews_wind_rule", "crews_perfect"]].copy())


def run_case_studies(cfg: PipelineConfig, spark, wind_threshold: float, with_division) -> None:
    feats = read_table(spark, cfg, "features")
    preds_main = read_table(spark, cfg, "predictions")
    counties = read_table(spark, cfg, "counties").select("fips", "lat", "lon")
    sc = allocate.default_scenario(cfg)
    factors = {r["score"]: r["factor"] for r in read_table(spark, cfg, "allocation_calibration").collect()}
    abbr_to_fips = {r["state_abbr"]: r["fips"][:2]
                    for r in read_table(spark, cfg, "counties").select("state_abbr", "fips").dropDuplicates(["state_abbr"]).collect()}

    summary_rows, detail = [], None
    for name, start, end, states in cfg.event_list():
        year = int(start[:4])
        if year not in cfg.years:
            continue
        divisions = sorted({STATE_TO_DIVISION[abbr_to_fips[s]] for s in states if s in abbr_to_fips})
        window = F.col("local_date").between(F.lit(start).cast("date"), F.lit(end).cast("date"))
        if year in cfg.test_years or cfg.retrain_case_studies.lower() not in ("yes", "true", "1"):
            source = "main model (event in test years)" if year in cfg.test_years else "main model (in-sample)"
            p = preds_main.filter(window)
        else:
            source = f"retrained without {year}"
            LOG.info("case study %s: retraining without %d", name, year)
            fm = model.fit(feats, cfg, train_filter=F.col("split").isin("train", "valid") & (F.col("year") != year),
                           cache=cache)
            p = model.predict(fm, feats.filter(window))
        p = with_division(spark, p.filter("has_forecast")).filter(F.col("division").isin(divisions))
        # Same validation-year level calibration as the main allocation.
        p = (p.withColumn("expected_ch", F.col("expected_ch") * factors.get("expected_ch", 1.0))
             .withColumn("ch_if_event", F.col("ch_if_event") * factors.get("expected_ch", 1.0))
             .withColumn("clim_ch", F.col("clim_ch") * factors.get("clim_ch", 1.0)))
        p = cache(p.select("division", "fips", "state_abbr", "county_name", "local_date", "customers",
                           "customer_hours", "severity", "severity_pred", "expected_ch", "clim_ch",
                           "fc_gust_max", "p_ge1", "p_ge3", "ch_if_event"))
        alloc = p.groupBy("division", "local_date").applyInPandas(
            functools.partial(_alloc_group, sc=sc, threshold=wind_threshold),
            "division string, fips string, local_date date, crews_model long, crews_wind_rule long, crews_perfect long")
        d = (p.join(alloc.drop("division"), ["fips", "local_date"], "left")
             .fillna(0, subset=["crews_model", "crews_wind_rule", "crews_perfect"])
             .join(counties, "fips", "left").withColumn("event", F.lit(name)))
        pdf = d.toPandas()
        summary_rows += _summarise(name, source, pdf, states, sc)
        detail = d if detail is None else detail.unionByName(d)

    if detail is not None:
        write_table(detail, cfg, "event_county")
    write_table(spark.createDataFrame(pd.DataFrame(summary_rows)), cfg, "event_summary")


def _summarise(name: str, source: str, pdf: pd.DataFrame, states, sc) -> list[dict]:
    """Forecast accuracy in the event states; allocation value across the divisions."""
    rows = []

    def add(group, metric, value):
        rows.append({"event": name, "model_source": source, "grp": group, "metric": metric,
                     "value": float(value)})

    ev = pdf[pdf.state_abbr.isin(states)]
    by_county = ev.groupby("fips").agg(actual=("customer_hours", "sum"), model=("expected_ch", "sum"),
                                       wind=("fc_gust_max", "max"), clim=("clim_ch", "sum"))
    add("actual", "customer_hours", by_county.actual.sum())
    add("model", "customer_hours_predicted", by_county.model.sum())
    add("climatology", "customer_hours_predicted", by_county.clim.sum())
    top_actual = set(by_county.nlargest(TOP_N, "actual").index)
    for group, col in (("model", "model"), ("wind_rule", "wind"), ("climatology", "clim")):
        add(group, f"top{TOP_N}_counties_hit", len(top_actual & set(by_county.nlargest(TOP_N, col).index)))
    major = ev[ev.severity >= 3]
    add("actual", "major_county_days", len(major))
    add("model", "major_county_days_flagged", int((major.p_ge3 >= 0.5).sum()))
    add("model", "major_county_days_level2plus", int((major.severity_pred >= 2).sum()))

    for group, col in (("model", "crews_model"), ("wind_rule", "crews_wind_rule"), ("perfect", "crews_perfect")):
        r = allocate.realized(pdf["customer_hours"].to_numpy(dtype="float64"),
                              pdf[col].to_numpy(dtype="int64"), sc)
        for k in ("crews_used", "avoided_ch", "net_usd"):
            add(group, k, r[k])
        in_states = pdf.state_abbr.isin(states)
        add(group, "crews_in_event_states", pdf.loc[in_states, col].sum())
    return rows
