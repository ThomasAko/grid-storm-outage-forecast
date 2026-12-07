"""The pipeline steps. Each takes a config and a Spark session.

Entry point on every platform: `jobs/run_step.py --step <name> ...`
(the download step, which needs no Spark, is `jobs/ingest_raw.py`).

    clean_outages -> build_weather -> build_forecasts -> build_features
      -> train_model -> allocate_crews -> case_studies -> publish
"""
from __future__ import annotations

import functools
import glob
import json
import os
import re
from datetime import timedelta

import pandas as pd
from pyspark.sql import functions as F

from . import allocate, clean, events, features, hrrr, model, tracking, weather
from .config import PipelineConfig
from .divisions import STATE_TO_DIVISION
from .spark_utils import (LAYERS, LOG, cache, read_table, storage_mode, table_exists, table_name,
                          write_table)

PRED_COLUMNS = ["fips", "state_abbr", "county_name", "local_date", "year", "split", "customers",
                "peak_out", "customer_hours", "severity", "has_forecast", "fc_gust_max", "clim_ch",
                "p_ge1", "p_ge2", "p_ge3", "p_ge4", "severity_pred", "ch_if_event", "expected_ch"]


def _ship_code_to_workers():
    """Python UDFs (mapInPandas / applyInPandas) run on workers that may not
    have this package installed (Databricks serverless); pickle it by value."""
    try:
        from pyspark import cloudpickle

        import outage_forecast

        for mod in (outage_forecast, hrrr, allocate):
            cloudpickle.register_pickle_by_value(mod)
    except Exception:  # noqa: BLE001
        pass


# --------------------------------------------------------------------------
def clean_outages(cfg: PipelineConfig, spark) -> None:
    """Bronze (Databricks only) -> silver outage tables and county reference."""
    counties = cache(clean.load_counties(spark, cfg))
    write_table(counties, cfg, "counties")
    counties = read_table(spark, cfg, "counties")

    raw = clean.read_raw_outages(spark, cfg)
    if storage_mode(cfg) == "unity_catalog":
        # Medallion bronze: the files as delivered, with lineage columns.
        write_table(raw, cfg, "eaglei_raw")
        raw = read_table(spark, cfg, "eaglei_raw")
    std = clean.standardize_outages(raw)
    clean15, dq = clean.clean_outages(std, counties, cfg)
    write_table(clean15.repartition("year"), cfg, "outages_15min", ["year"])
    write_table(dq.coalesce(1), cfg, "data_quality")

    clean15 = cache(read_table(spark, cfg, "outages_15min"))
    gaps = clean.collection_gaps(clean15, cfg)
    write_table(gaps.coalesce(1), cfg, "collection_gaps")
    write_table(clean.county_first_seen(clean15).coalesce(1), cfg, "county_coverage")
    gaps = read_table(spark, cfg, "collection_gaps")
    write_table(clean.daily_outages(clean15, gaps), cfg, "outages_daily", ["year"])


def build_weather(cfg: PipelineConfig, spark) -> None:
    """Observed weather (GHCN-Daily): used only for conditions up to day d-2."""
    counties = read_table(spark, cfg, "counties")
    stations = weather.read_stations(spark, cfg)
    links = weather.county_station_links(counties, stations, cfg.station_radius_km)
    write_table(links.coalesce(4), cfg, "county_stations")
    links = read_table(spark, cfg, "county_stations")

    linked = links.select("station_id").distinct()
    obs = weather.read_observations(spark, cfg).join(F.broadcast(linked), "station_id")
    daily = weather.county_day_weather(weather.station_days(obs), links).withColumn("year", F.year("date"))
    write_table(daily.repartition("year"), cfg, "weather_daily", ["year"])


def build_forecasts(cfg: PipelineConfig, spark) -> None:
    """HRRR day-ahead forecasts -> county-day table. Incremental: dates already
    in the table are skipped, so an interrupted run resumes where it stopped."""
    grid_path = cfg.path("derived", "hrrr_county_grid.npz")
    dates = hrrr.run_dates(cfg.start_date, f"{max(cfg.years)}-12-31")
    try:
        hrrr.load_grid(grid_path)
    except Exception:  # noqa: BLE001  (first run: build the county mapping once)
        sample = next(d for d in dates if _run_exists(cfg, d))
        LOG.info("building HRRR county grid from run %s", sample)
        hrrr.save_grid(hrrr.build_county_grid(cfg, sample), grid_path)

    done = set()
    if table_exists(spark, cfg, "hrrr_daily"):
        done = {r[0] for r in read_table(spark, cfg, "hrrr_daily").select("date").distinct().collect()}
    todo = [d for d in dates if d + timedelta(days=1) not in done] if done else dates
    LOG.info("HRRR runs to process: %d (already done: %d)", len(todo), len(done))
    if not todo:
        return
    _ship_code_to_workers()
    schema = "fips string, date date, " + ", ".join(f"{c} double" for c in hrrr.OUTPUT_COLUMNS)
    fn = functools.partial(hrrr.run_partition, base=cfg.hrrr_base, cycle=cfg.hrrr_cycle,
                           fh0=cfg.hrrr_first_fh, fh1=cfg.hrrr_last_fh, grid_path=grid_path,
                           step=cfg.hrrr_hour_step)
    # Written in batches so an interrupted run keeps what it finished.
    size = max(1, cfg.hrrr_batch_days)
    for i in range(0, len(todo), size):
        batch = todo[i:i + size]
        runs = spark.createDataFrame(pd.DataFrame({"run_date": batch}))
        runs = runs.repartition(max(1, min(cfg.hrrr_partitions, len(batch))))
        out = runs.mapInPandas(fn, schema).withColumn("year", F.year("date"))
        write_table(out, cfg, "hrrr_daily", ["year"], mode="append" if (done or i > 0) else "overwrite")
        LOG.info("HRRR batch %d-%d of %d written", i + 1, i + len(batch), len(todo))


def _run_exists(cfg, run_date) -> bool:
    try:
        hrrr.read_bytes(hrrr.grib_path(cfg.hrrr_base, run_date, cfg.hrrr_cycle, cfg.hrrr_first_fh) + ".idx")
        return True
    except Exception:  # noqa: BLE001
        return False


def build_features(cfg: PipelineConfig, spark) -> None:
    counties = read_table(spark, cfg, "counties")
    first_seen = read_table(spark, cfg, "county_coverage")
    gaps = read_table(spark, cfg, "collection_gaps")
    daily = read_table(spark, cfg, "outages_daily")
    observed = read_table(spark, cfg, "weather_daily").drop("year")
    forecast = read_table(spark, cfg, "hrrr_daily").drop("year")
    panel = features.county_day_panel(counties, first_seen, gaps, cfg)
    feats = features.build_features(panel, daily, observed, forecast, cfg)
    write_table(feats.repartition("year"), cfg, "features", ["year"])


def train_model(cfg: PipelineConfig, spark) -> None:
    feats = read_table(spark, cfg, "features").filter(F.col("split") != "unused")
    with tracking.run(cfg, "train_severity_and_customer_hours") as tr:
        fm = model.fit(feats, cfg, cache=cache)
        pred = model.predict(fm, feats).select(*PRED_COLUMNS)
        write_table(pred.repartition("year"), cfg, "predictions", ["year"])
        write_table(fm.enc_county, cfg, "county_encodings")

        pred = read_table(spark, cfg, "predictions")
        metrics, confusion = model.evaluate(pred, cache=cache)
        importance = model.feature_importance(fm)
        write_table(spark.createDataFrame(metrics).coalesce(1), cfg, "model_metrics")
        write_table(spark.createDataFrame(confusion).coalesce(1), cfg, "severity_confusion")
        write_table(spark.createDataFrame(importance).coalesce(1), cfg, "feature_importance")

        tr.log_params(cfg)
        tr.log_metrics(metrics)
        tr.log_dict({"smearing_factor": fm.smear, "feature_importance": importance}, "model_details.json")
        if storage_mode(cfg) != "unity_catalog":
            for name, pm in fm.models.items():
                pm.write().overwrite().save(cfg.path("models", name))
        example = model.add_encodings(feats.filter("has_forecast").limit(5), fm)
        tr.log_models(fm, example, cfg)


def _with_division(spark, df):
    div = spark.createDataFrame(list(STATE_TO_DIVISION.items()), "st string, division string")
    return (df.withColumn("st", F.substring("fips", 1, 2))
            .join(F.broadcast(div), "st").drop("st"))


ALLOC_INPUT = ["division", "local_date", "split", "fips", "customers", "customer_hours",
               "expected_ch", "p_ge1", "ch_if_event", "clim_ch", "fc_gust_max"]
DAILY_SCHEMA = ("division string, local_date date, split string, scenario_id int, policy string, "
                "wind_threshold double, crews_used long, avoided_ch double, benefit_usd double, "
                "cost_usd double, net_usd double")
COUNTY_SCHEMA = ("division string, split string, fips string, local_date date, customers double, "
                 "customer_hours double, expected_ch double, fc_gust_max double, crews_model long, "
                 "crews_wind_rule long, crews_perfect long")


def _group_policies(pdf, scenarios):
    rows = []
    key = {k: pdf[k].iloc[0] for k in ("division", "local_date", "split")}
    for sc in scenarios:
        for r in allocate.policies(pdf, sc):
            rows.append({**key, "scenario_id": sc.scenario_id, **r})
    out = pd.DataFrame(rows)
    out["wind_threshold"] = out["wind_threshold"].astype("float64")
    return allocate.plain_strings(out)


def _group_alloc(pdf, sc, threshold):
    res = allocate.allocations(pdf, sc, threshold)
    res["division"], res["split"] = pdf["division"].iloc[0], pdf["split"].iloc[0]
    res = res[(res.crews_model + res.crews_wind_rule + res.crews_perfect) > 0]
    return allocate.plain_strings(res[["division", "split", "fips", "local_date", "customers", "customer_hours",
                                       "expected_ch", "fc_gust_max", "crews_model", "crews_wind_rule",
                                       "crews_perfect"]].copy())


def allocate_crews(cfg: PipelineConfig, spark) -> None:
    """Optimise crews per division-day for every policy and cost scenario."""
    _ship_code_to_workers()
    preds = read_table(spark, cfg, "predictions").filter(
        F.col("split").isin("valid", "test") & F.col("has_forecast"))
    preds = _with_division(spark, preds).select(*ALLOC_INPUT)
    # Level calibration on the validation year: scale each forecast so its
    # total matches actual customer-hours there. The optimiser spends crews in
    # proportion to expected damage, so a forecast that is right on ranking
    # but low on level would under-stage. Test years are not used.
    tot = preds.filter(F.col("split") == "valid").agg(
        F.sum("customer_hours").alias("a"), F.sum("expected_ch").alias("m"), F.sum("clim_ch").alias("c")).first()
    f_model = float(tot["a"] / tot["m"]) if tot["m"] else 1.0
    f_clim = float(tot["a"] / tot["c"]) if tot["c"] else 1.0
    LOG.info("validation calibration: model x%.3f, climatology x%.3f", f_model, f_clim)
    write_table(spark.createDataFrame(pd.DataFrame([{"score": "expected_ch", "factor": f_model},
                                                    {"score": "clim_ch", "factor": f_clim}])),
                cfg, "allocation_calibration")
    preds = (preds.withColumn("expected_ch", F.col("expected_ch") * f_model)
             .withColumn("ch_if_event", F.col("ch_if_event") * f_model)
             .withColumn("clim_ch", F.col("clim_ch") * f_clim))
    scenarios = allocate.sensitivity_scenarios(cfg)
    write_table(spark.createDataFrame(pd.DataFrame([allocate.scenario_dict(s) for s in scenarios])),
                cfg, "allocation_scenarios")

    daily = preds.groupBy("division", "local_date", "split").applyInPandas(
        functools.partial(_group_policies, scenarios=scenarios), DAILY_SCHEMA)
    write_table(daily, cfg, "allocation_daily")
    daily = read_table(spark, cfg, "allocation_daily")
    totals = (daily.groupBy("scenario_id", "split", "policy", "wind_threshold")
              .agg(*[F.sum(c).alias(c) for c in ("crews_used", "avoided_ch", "benefit_usd", "cost_usd", "net_usd")])
              .toPandas())
    summary = summarize_policies(totals)
    write_table(spark.createDataFrame(summary), cfg, "allocation_summary")

    sc0 = allocate.default_scenario(cfg)
    t0 = wind_threshold_for(summary, 0)
    county = preds.groupBy("division", "local_date", "split").applyInPandas(
        functools.partial(_group_alloc, sc=sc0, threshold=t0), COUNTY_SCHEMA)
    write_table(county, cfg, "allocation_county")


def summarize_policies(totals: pd.DataFrame) -> pd.DataFrame:
    """Pick the wind-rule threshold on validation per scenario; compare on both splits."""
    rows = []
    for sid, g in totals.groupby("scenario_id"):
        wind_valid = g[(g.policy == "wind_rule") & (g.split == "valid")]
        t = float(wind_valid.sort_values("net_usd", ascending=False).iloc[0]["wind_threshold"]) \
            if len(wind_valid) else float("nan")
        for split in ("valid", "test"):
            s = g[g.split == split]
            if s.empty:
                continue
            perfect = float(s[s.policy == "perfect"]["net_usd"].sum())
            picks = [s[s.policy == p] for p in ("model", "climatology", "perfect")]
            picks.append(s[(s.policy == "wind_rule") & (s.wind_threshold == t)])
            for p in picks:
                for _, r in p.iterrows():
                    rows.append({"scenario_id": int(sid), "split": split, "policy": r["policy"],
                                 "wind_threshold": t if r["policy"] == "wind_rule" else None,
                                 "crews_used": int(r["crews_used"]), "avoided_ch": float(r["avoided_ch"]),
                                 "benefit_usd": float(r["benefit_usd"]), "cost_usd": float(r["cost_usd"]),
                                 "net_usd": float(r["net_usd"]),
                                 "pct_of_perfect": 100 * float(r["net_usd"]) / perfect if perfect else None})
            rows.append({"scenario_id": int(sid), "split": split, "policy": "none", "wind_threshold": None,
                         "crews_used": 0, "avoided_ch": 0.0, "benefit_usd": 0.0, "cost_usd": 0.0,
                         "net_usd": 0.0, "pct_of_perfect": 0.0})
    out = pd.DataFrame(rows)
    out["wind_threshold"] = out["wind_threshold"].astype("float64")
    out["pct_of_perfect"] = out["pct_of_perfect"].astype("float64")
    return out


def wind_threshold_for(summary: pd.DataFrame, scenario_id: int) -> float:
    s = summary[(summary.scenario_id == scenario_id) & (summary.policy == "wind_rule")]
    return float(s["wind_threshold"].iloc[0]) if len(s) else allocate.WIND_GRID[len(allocate.WIND_GRID) // 2]


def case_studies(cfg: PipelineConfig, spark) -> None:
    _ship_code_to_workers()
    summary = read_table(spark, cfg, "allocation_summary").toPandas()
    events.run_case_studies(cfg, spark, wind_threshold_for(summary, 0), _with_division)


def publish(cfg: PipelineConfig, spark) -> None:
    """Analysis SQL as views (Databricks) or as checked queries (elsewhere),
    plus reports/summary.json for the README results section."""
    mode = storage_mode(cfg)
    if mode == "glue_catalog":
        LOG.info("Glue/Athena: the analysis SQL is installed as Athena saved queries by Terraform")
    elif mode == "parquet":
        for name in LAYERS:
            path = cfg.curated(name)
            if os.path.isdir(path):
                spark.read.parquet(path).createOrReplaceTempView(name)
    for path in (sorted(_sql_files()) if mode != "glue_catalog" else []):
        stem = os.path.splitext(os.path.basename(path))[0]
        query = _strip_sql(open(path).read())
        if mode == "unity_catalog":
            query = qualify_tables(query, cfg)
            view = f"{cfg.uc_catalog}.{cfg.gold_schema}.v_{stem}"
            spark.sql(f"CREATE OR REPLACE VIEW {view} AS {query}")
            LOG.info("view %s", view)
        else:
            n = len(spark.sql(query).collect())
            LOG.info("query %s ok (%d rows)", stem, n)

    def rows(name):
        return [r.asDict() for r in read_table(spark, cfg, name).collect()]

    report = {
        "assumptions": {**allocate.scenario_dict(allocate.default_scenario(cfg)),
                        "severity_thresholds": list(cfg.severity_thresholds),
                        "note": "Cost parameters are illustrative placeholders, not utility data."},
        "splits": {"start_date": cfg.start_date, "end_year": max(cfg.years),
                   "train_end_year": cfg.train_end_year,
                   "valid_years": list(cfg.valid_years), "test_years": list(cfg.test_years),
                   "valid_start": cfg.valid_start, "test_start": cfg.test_start,
                   "hrrr_hour_step": cfg.hrrr_hour_step},
        "model_metrics": rows("model_metrics"),
        "severity_confusion": rows("severity_confusion"),
        "feature_importance": rows("feature_importance"),
        "allocation_summary": rows("allocation_summary"),
        "allocation_scenarios": rows("allocation_scenarios"),
        "event_summary": rows("event_summary"),
    }
    _write_text(cfg.path("reports", "summary.json"), json.dumps(report, indent=2, default=str))


def qualify_tables(query: str, cfg: PipelineConfig) -> str:
    names = "|".join(sorted(LAYERS, key=len, reverse=True))
    pattern = re.compile(rf"\b(FROM|JOIN)\s+({names})\b", re.IGNORECASE)
    return pattern.sub(lambda m: f"{m.group(1)} {table_name(cfg, m.group(2))}", query)


def _strip_sql(text: str) -> str:
    lines = [ln for ln in text.splitlines() if not ln.strip().startswith("--")]
    return "\n".join(lines).strip().rstrip(";")


def _sql_files() -> list[str]:
    here = os.path.dirname(os.path.abspath(__file__))
    for base in (os.path.join(here, "_sql"),                       # installed wheel
                 os.path.join(here, "..", "..", "sql", "analysis"),  # source checkout
                 "sql/analysis", "../sql/analysis"):
        files = glob.glob(os.path.join(base, "*.sql"))
        if files:
            return files
    raise FileNotFoundError("sql/analysis not found next to the package")


def _write_text(path: str, text: str) -> None:
    hrrr.write_bytes(path, text.encode())


STEPS = {
    "clean_outages": clean_outages,
    "build_weather": build_weather,
    "build_forecasts": build_forecasts,
    "build_features": build_features,
    "train_model": train_model,
    "allocate_crews": allocate_crews,
    "case_studies": case_studies,
    "publish": publish,
}

