# Running on Databricks

The same pipeline code runs as a **serverless Lakeflow job** deployed with a
**Databricks Asset Bundle** (`databricks.yml` + `resources/`). On Databricks
the storage layer switches from parquet folders to **Delta tables in Unity
Catalog**, organised as a medallion architecture, and training is tracked in
**MLflow** with the model registered in Unity Catalog.

## What gets created

| Object | Name (dev mode adds a per-user prefix) | Purpose |
|---|---|---|
| Schema | `<catalog>.storm_outage_bronze` | Landing volume with the raw files; `eaglei_raw` Delta table (files as delivered + `source_file`, `ingested_at`) |
| Volume | `<catalog>.storm_outage_bronze.landing` | EAGLE-I CSVs, Census gazetteer, GHCN-Daily yearly CSVs, `reports/summary.json` |
| Schema | `<catalog>.storm_outage_silver` | `counties`, `outages_15min`, `outages_daily`, `collection_gaps`, `county_coverage`, `data_quality`, `county_stations`, `weather_daily`, `hrrr_daily` |
| Schema | `<catalog>.storm_outage_gold` | `features`, `predictions`, `model_metrics`, `severity_confusion`, `feature_importance`, `allocation_*`, `event_summary`, `event_county`, eleven `v_*` analysis views |
| Models | `<catalog>.storm_outage_gold.storm_outage_ge1` .. `_ge4`, `storm_outage_ch` | Severity-level classifiers and customer-hours regressor (Spark ML pipelines), alias `champion` |
| Experiment | `/Users/<you>/storm-outage-forecast` | Parameters, metrics per split, feature importances, smearing factor, five model artifacts |
| Job | `storm-outage-pipeline` | 9 tasks on serverless compute (weather and HRRR in parallel); monthly schedule, paused |
| Notebook | `notebooks/what_if_crew_budget` | Re-runs the crew allocation with your own budget and costs (widgets) |

Delta features used:

- **Liquid clustering** (`clusterBy`) on date and county instead of hive-style
  partitions, which Databricks recommends for tables below the terabyte range.
- **CHECK constraints** on silver and gold tables (no negative outage counts,
  5-digit FIPS codes, probabilities between 0 and 1): a later bad write fails
  instead of silently corrupting the table.
- **Table comments** for every table, visible in Catalog Explorer.

## Platform-specific code paths

| Concern | Local / Glue | Databricks serverless |
|---|---|---|
| Spark session | classic | Spark Connect (provided by the platform) |
| SQL dialect | Spark 3.5 defaults | ANSI on: every parse of raw text uses `try_cast` / `try_to_timestamp` so a malformed row becomes NULL instead of failing the job |
| Tables | parquet (+ Glue catalog) | Delta in Unity Catalog, `catalog.schema.table` |
| `cache()` | used | used where the serverless environment supports it, skipped otherwise |
| Model storage | folder | MLflow + Unity Catalog registry |
| Analysis SQL | Athena saved queries / DuckDB | `v_*` views in the gold schema for Databricks SQL |

The Databricks path is tested locally (`pytest -m connect`) over a local Spark
Connect server with ANSI mode on, MLflow logging and model registration,
and catalog-qualified table names. Delta and Unity Catalog themselves only
exist on Databricks, so that test uses parquet and Spark's built-in catalog;
liquid clustering, constraints and comments run only on the platform.

## Which Databricks account

**Databricks Free Edition** (no cost, serverless only). Outbound internet is
limited to a set of trusted domains unless you verify your account with
LinkedIn, so `ingest_raw` may not reach Figshare or NOAA, and
`build_forecasts` needs to reach `noaa-hrrr-bdp-pds.s3.amazonaws.com`. Ways
round that:

1. Verify with LinkedIn (Free Edition settings), which unlocks outbound internet.
2. Or download on your laptop and upload into the volume; `ingest_raw` skips
   files that are already there:

   ```bash
   python jobs/ingest_raw.py --data_root data --years 2019-2024 --with_ghcn yes
   databricks fs cp -r data/raw dbfs:/Volumes/workspace/<bronze schema>/landing/raw
   ```

   HRRR is too large to upload this way; for Free Edition the LinkedIn
   verification route is the practical one.

Free Edition also enforces a daily compute quota, so the `free` target runs
2021-2024 (train 2021, validate 2022, test 2023-2024). The HRRR step is
incremental: if the quota stops it, re-running the job continues where it
left off.

**Databricks on AWS** (14-day trial with usage credits, or a paid workspace):
use the `full` target for August 2018-2024. A serverless workspace needs no AWS
setup; a classic workspace deploys a VPC and NAT gateway into your AWS
account, which AWS bills separately.

## Deploy and run

Install a recent Databricks CLI (bundles, volumes and experiments support) and log in:

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
databricks bundle validate -t free
databricks bundle deploy   -t free
databricks bundle run      -t free storm_outage_pipeline
```

Use `-t full` on a trial or paid workspace. If your catalog is not named
`workspace`, add `--var catalog=<name>`. Cost assumptions are bundle variables
too, e.g. `--var crew_cost_per_day=12000 --var crews_per_division=80`.

Python dependencies installed on the serverless environment: `mlflow`,
`pygrib` (GRIB2 decoding, bundles ecCodes), `shapely`, `pyshp`.

## Dashboard

After the run, build an AI/BI dashboard on the gold views (about ten minutes
in the UI: **Dashboards -> Create -> Add data -> choose the views**):

| Tile | View | Visual |
|---|---|---|
| Data quality | `v_01_data_quality` | table |
| Worst days nationally | `v_02_worst_days_national` | bar, date vs customer-hours |
| Burden by state and month | `v_03_state_month_burden` | heatmap |
| Severity by forecast gust | `v_04_forecast_gust_vs_severity` | bar |
| Model vs rules of thumb | `v_05_model_vs_baselines` | grouped bar, PR-AUC by level |
| Predicted vs actual level | `v_06_severity_confusion` | table / heatmap |
| Lift by decile | `v_07_lift_by_decile` | bar |
| Crew allocation value | `v_08_crew_allocation_value` | bar, net value by policy |
| Sensitivity | `v_09_sensitivity` | table |
| Named storms | `v_10_named_storms` | table; plus a point map from `event_county` (lat, lon, crews) |
| Daily watchlist | `v_11_daily_watchlist` | table |

A Genie space on the gold schema lets a non-technical user ask questions such
as "which Georgia counties had the highest expected customer-hours on 2024-09-27?"
in plain English.

## Not used, and why

- **Model Serving**: it cannot host Spark ML models (no JVM in the serving
  container). The forecast is a daily batch product run when the HRRR
  forecast arrives, so batch scoring in the job is the right pattern anyway.
- **Lakeflow Declarative Pipelines (DLT)**: the cleaning logic is plain
  PySpark so it runs unchanged on Glue and locally. Rewriting the silver layer
  as a declarative pipeline with expectations would be a natural next step on
  a Databricks-only engagement.
