# Storm outage forecasting and crew allocation

**Tomorrow's storm: how bad will it be in each county, and where should a
limited pool of repair crews go today?**

An end-to-end data science project for the power & utilities sector. Over six
years of US county-level outage records (DOE/ORNL EAGLE-I, every 15 minutes)
are joined with **NOAA's real archived HRRR weather forecasts** (an estimated
0.3-0.5 TB of GRIB2 read by byte range) to forecast outage **severity** and **expected
customer-hours** the day before a storm. An **optimiser** then turns the
forecast into a crew allocation under a fixed regional budget, and its value
is measured in dollars against today's rule of thumb and against perfect
foresight, overall and storm by storm (Ida, Ian, Beryl, Helene, Milton).

Built with **PySpark**, **Spark ML**, **SQL** and **MLflow**; one codebase
deploys to **Databricks** (Asset Bundle, Unity Catalog, Delta Lake) or to
**AWS** (Glue, Athena, Step Functions, Lambda) with Terraform.

| | |
|---|---|
| Client | Regional mutual-assistance group or multi-state utility sharing a limited pool of line crews |
| Decision | Where to pre-stage crews for tomorrow, decided when the afternoon forecast arrives |
| Data | EAGLE-I outages Aug 2018-2024; NOAA HRRR forecasts (AWS Open Data); NOAA GHCN-Daily; Census gazetteer and county boundaries |
| Techniques | Large-scale cleaning; byte-range GRIB2 ingestion and grid-to-county spatial aggregation; leakage-safe features; ordinal severity model from binary GBTs; hurdle model for customer-hours with smearing correction; calibration; integer resource allocation (exact greedy for concave returns); time-based validation; sensitivity analysis; out-of-sample storm replays |
| Databricks | Asset Bundles, serverless jobs, Unity Catalog (bronze/silver/gold, volume, model registry), Delta Lake (liquid clustering, CHECK constraints), MLflow, Databricks SQL views, what-if notebook |
| AWS | Glue (PySpark), S3, Glue Data Catalog, Athena, Step Functions, Lambda, Terraform |

## 1. Business questions

1. **Severity:** which counties face an outage event tomorrow, and how bad
   (minor, moderate, major, severe)?
2. **Impact:** how many customer-hours of interruption should each county expect?
3. **Allocation:** with a fixed number of crews per region, where should they go?
4. **Value:** how much better than today's wind rule, under the client's own
   cost assumptions, and how close to perfect foresight?
5. **Proof:** how would it have done on Ida, Ian, Beryl, Helene and Milton?

Framing, definitions, crew benefit model, assumptions and limits:
[docs/business_case.md](docs/business_case.md).

## 2. The data science problem

- **Unit:** county x day. **Decision time:** ~1:30-2 pm Central the day
  before, when the 18Z HRRR run is published.
- **Inputs:** the HRRR forecast for the day (peak gust, area above damaging
  gust thresholds, rain, freezing rain, snow, storm rotation, temperature),
  observed rain and snow up to two days before (wet soil topples trees),
  outages up to two days before, county size, density, location and season,
  and county history learned from training years only.
- **Targets:** severity level 0-4 by peak customers out (1k / 5k / 25k / 100k)
  and customer-hours.
- **Models:** P(level >= k) for k = 1..4 (four GBT classifiers, made
  monotone) and customer-hours on event days (GBT regressor on log scale,
  smearing-corrected) combine into level probabilities and expected
  customer-hours.
- **Decision:** crews per county from an optimiser that maximises expected
  avoided outage cost minus crew cost within each region's daily crew pool.
- **Validation:** train Aug 2018-2021, validate 2022, test 2023-2024.
  Storms in training years are replayed with a model retrained without that
  year.

## 3. Pipeline

```
ingest_raw -> clean_outages -> build_weather ----\
                            \-> build_forecasts --> build_features -> train_model
                                  -> allocate_crews -> case_studies -> publish
```

Every Spark step is `jobs/run_step.py --step <name>`: a task in the
Databricks job, a Glue job on AWS, or a local run.

| Step | What happens |
|---|---|
| `ingest_raw` | Streams EAGLE-I (Figshare), the Census gazetteer and county boundaries, and GHCN-Daily into the landing zone. HRRR is never copied. |
| `clean_outages` | Bronze to silver: unifies schemas across years, repairs FIPS codes, removes duplicates, impossible counts and national collection gaps, converts UTC to local days, builds daily peak and customer-hours. |
| `build_weather` | Observed GHCN-Daily weather per county-day (stations linked to counties with a grid-bucketed spatial join). |
| `build_forecasts` | For every day, reads only the needed fields of the 18Z HRRR run from the day before (HTTP range requests guided by the `.idx` files), decodes GRIB2 on Spark workers, and summarises the ~1.9 million 3 km grid points inside each county polygon. Incremental: an interrupted run resumes. |
| `build_features` | County x day panel with severity, customer-hours and leakage-safe features. |
| `train_model` | Five Spark ML GBT models; predictions, metrics, level confusion matrix; MLflow tracking and Unity Catalog registry. |
| `allocate_crews` | Calibrates forecast levels on 2022, then optimises crews per division-day for the model, county history and perfect foresight, and runs the wind rule at 11 thresholds; 72 cost scenarios. |
| `case_studies` | Replays the named storms out of sample: forecast accuracy, counties found, crews placed, net value per policy. |
| `publish` | Analysis SQL as gold views (Databricks) and `reports/summary.json`. |

Architecture, tables and cost: [docs/architecture.md](docs/architecture.md).
Databricks specifics: [docs/databricks.md](docs/databricks.md).
Sources, cleaning rules and columns: [docs/data_dictionary.md](docs/data_dictionary.md).

## 4. SQL analysis

`sql/analysis/` holds the queries a consultant would show a client. They
become `v_*` views on Databricks, Athena saved queries on AWS, and run on a
laptop with DuckDB (`scripts/query_local.py`).

| Query | Question |
|---|---|
| `01_data_quality` | How much raw data was removed, and why? |
| `02_worst_days_national` | Do the worst days match known storms? |
| `03_state_month_burden` | Where and when is the outage burden concentrated? |
| `04_forecast_gust_vs_severity` | How does severity climb with the forecast gust? |
| `05_model_vs_baselines` | Severity and customer-hours forecast quality vs rules of thumb |
| `06_severity_confusion` | Predicted vs actual level |
| `07_lift_by_decile` | How much of the burden sits in the top-risk decile? |
| `08_crew_allocation_value` | What is allocating crews with the model worth? |
| `09_sensitivity` | Does that hold under 72 cost scenarios? |
| `10_named_storms` | Ida, Ian, Beryl, Helene, Milton |
| `11_daily_watchlist` | One day's ranked counties with recommended crews |

## 5. Results

Written from a real run by `scripts/make_results_md.py` into
`reports/RESULTS.md`. No figures appear here until they come from the real
data. Dollar values rest on **illustrative** cost assumptions; re-run them
with a client's numbers using `scripts/what_if.py` or the Databricks
`notebooks/what_if_crew_budget` notebook.

## 6. Run it

### Tests (no downloads)

```bash
make install
make test             # unit tests, including the optimiser against brute force
make test-e2e         # every step + every SQL query on generated data (real GRIB2 files)
make test-databricks  # Databricks code path over local Spark Connect (ANSI SQL, MLflow registry)
```

`tests/make_fixtures.py` generates synthetic files with the real layouts and
defects (EAGLE-I quirks, GHCN, HRRR GRIB2 with `.idx` indexes, a county
shapefile). Its numbers mean nothing.

### Databricks

```bash
databricks auth login --host https://<workspace>.cloud.databricks.com
databricks bundle deploy -t full     # trial or paid workspace; -t free on Free Edition (2021-2024)
databricks bundle run    -t full storm_outage_pipeline
```

### AWS (Glue + Athena)

```bash
scripts/deploy.sh -var budget_email=you@example.com
scripts/run_pipeline.sh
scripts/teardown.sh
```

## 7. Repository layout

```
src/outage_forecast/   clean, weather, hrrr, features, model, allocate, events, tracking, pipeline
jobs/                  run_step.py (every Spark step) and ingest_raw.py (downloads)
sql/analysis/          analysis queries (Databricks SQL / Athena / DuckDB)
databricks.yml         Databricks Asset Bundle; resources/ holds the job and Unity Catalog objects
notebooks/             what-if crew budget notebook (Databricks)
infra/terraform/       AWS: S3, Glue, Step Functions, Athena, Lambda, IAM, budget
api/                   Lambda risk API (AWS)
scripts/               local run, what-if, deploy, run, teardown, results report
tests/                 unit, end-to-end and Spark Connect tests; synthetic data generator
docs/                  business case, architecture, Databricks, data dictionary
```

## 8. Limitations and next steps

- Calibrate the crew benefit curve with a utility's restoration records.
- Carry staged crews across the days of a multi-day storm (a multi-period allocation).
- Extend to day 2-3 with a longer-range forecast model.
- Run at service-center or feeder level with utility data; add vegetation
  and asset-age features.
- On Databricks: rewrite the silver layer as a Lakeflow declarative pipeline
  with expectations; schedule daily scoring from the latest HRRR run.

## Data credits

EAGLE-I: Brelsford et al. (2024), *Scientific Data* 11, 271, ORNL / DOE CESER.
NOAA HRRR and GHCN-Daily via the AWS Open Data Sponsorship Program.
US Census Bureau gazetteer and cartographic boundary files.
