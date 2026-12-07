# Storm outage forecasting and crew allocation

**Tomorrow's storm: how bad will it be in each county, and where should a
limited pool of repair crews go today?**

An end-to-end data science project for the power & utilities sector. US
county-level outage records (DOE/ORNL EAGLE-I, every 15 minutes) are joined
with **NOAA's real archived HRRR weather forecasts** (GRIB2, read by byte
range) to forecast outage **severity** and **expected customer-hours** the
day before a storm. An **optimiser** then turns the forecast into a crew
allocation under a fixed regional budget, and its value is measured in
dollars against today's rule of thumb and against perfect foresight, overall
and storm by storm.

**Status:** version 1 ran end to end on Databricks Free Edition at demo scale
(2023-2024, every 3rd forecast hour), replaying Hurricanes Beryl, Helene and
Milton. Its results and what they motivate for version 2 are in
[section 5](#5-results-version-1). The pipeline is built for the full
August 2018-2024 window (target `full`).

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

## 5. Results (version 1)

### Scope of the run

| | Version 1 (this run) |
|---|---|
| Platform | Databricks Free Edition, serverless job (bundle target `free`) |
| Weather forecast | HRRR 18Z run of the day before, every 3rd forecast hour (12, 15, ..., 36) |
| Training | January-December 2023 |
| Validation (tuning, calibration) | January-June 2024 |
| Test (reported once) | July-December 2024: Hurricanes Beryl, Helene and Milton |
| Counties | All US counties monitored by EAGLE-I |

### What works: the forecast ranks risk far better than current practice

PR-AUC on the test period (higher is better; a random ranking scores the base rate):

| Method | Minor+ (>= 1k out) | Moderate+ (>= 5k) | Major+ (>= 25k) | Severe (>= 100k) |
|---|---|---|---|---|
| Model (HRRR forecast + history) | 0.357 | 0.174 | 0.037 | 0.014 |
| Forecast peak gust | 0.081 | 0.034 | 0.019 | 0.013 |
| County history | 0.213 | 0.073 | 0.015 | 0.003 |
| Base rate | 0.046 | 0.007 | 0.001 | 0.0002 |

- The model's PR-AUC is 8x (Minor+) to about 70x (Severe) a random ranking,
  and above both rules of thumb at every level.
- The 1% of county-days the model rates riskiest hold **34%** of all
  customer-hours of interruption, against 18% for the forecast-gust ranking
  and 14% for county history.
- The worst days in the cleaned data fall on Helene (27-28 Sep 2024), Milton
  (10-11 Oct) and Beryl (8-10 Jul): the data pipeline is sound.

### What does not work yet: the size of extreme storms

| Storm | Actual customer-hours | Forecast customer-hours | Top-20 worst counties found (model / gust rule) |
|---|---|---|---|
| Beryl | 114.7 M | 2.1 M (2%) | 13 / 12 |
| Helene | 144.9 M | 12.8 M (9%) | 2 / 0 |
| Milton | 136.9 M | 1.0 M (1%) | 13 / 16 |

On ordinary days the size forecast is roughly right (validation-period
calibration factor 1.46), but hurricanes are underestimated by one to two
orders of magnitude, and most of Helene's worst-hit counties were missed by every method.
Two causes: the model trained on one year (2023) with no storm of this size,
and tree models cannot predict values beyond what they saw in training.

### Crew allocation (illustrative costs)

Test period, 100 crews per Census division per day:

| Policy | Crew-days | Customer-hours avoided | Net value | Share of perfect foresight |
|---|---|---|---|---|
| Perfect foresight | 20,092 | 61.5 M | $313.6 M | 100% |
| No pre-staging | 0 | 0 | $0 | 0% |
| **Model** | 12,052 | 17.2 M | -$8.6 M | -3% |
| Gust rule (>= 36 m/s, tuned on validation) | 7,600 | 2.5 M | -$88.5 M | -28% |
| County history | 15,176 | 10.2 M | -$125.5 M | -40% |

- The model's allocation beats the gust rule in **all 72** cost scenarios
  tested (crew budget, crew cost, value per customer-hour, achievable
  speed-up), so the comparison with today's practice does not hinge on the
  assumed costs.
- During the hurricanes themselves every policy creates value (model $1.7 M /
  $5.4 M / $1.5 M on Beryl / Helene / Milton; perfect foresight $10.2 M /
  $19.2 M / $13.3 M). Over the whole half-year, false alarms on ordinary
  days outweigh it: no policy beats staging nothing yet.
- Perfect foresight shows $314 M of value available in the period: the
  limit is forecast accuracy on big storms, not the optimiser.

Dollar values rest on **illustrative** cost assumptions (`$15,000` per
crew-day, `$10` per customer-hour avoided, up to 5,000 customer-hours avoided
per crew, at most 30% of a county's customer-hours avoidable), not utility
data. Re-run them with a client's numbers using `scripts/what_if.py` or the
Databricks `notebooks/what_if_crew_budget` notebook.

### Version 2: what version 1 motivates

| Finding in version 1 | Change in version 2 |
|---|---|
| One training year, no hurricane of Beryl/Helene/Milton size | Train on 2020-2022: Laura (2020), Ida (2021), Ian (2022) |
| Validation on a calm half-year; calibration (x1.46) cannot fix storm size | Validate on all of 2023, including hurricane season |
| Test covers half a year | Test on all of 2024 |
| Two storms out of sample | Five storm replays; Ida and Ian with a model retrained without their year |

Run with: `databricks bundle deploy -t free --var years=2020-2024
--var start_date=2020-01-01 --var valid_start=2023-01-01
--var test_start=2024-01-01 --var events=""`, then `databricks bundle run`.
Next modelling steps if storm size stays underestimated: a separate model
for hurricane days, and fewer false alarms by requiring a minimum forecast
probability before staging.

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

- Version 2 run with a longer training window (section 5).
- Calibrate the crew benefit curve with a utility's restoration records.
- Carry staged crews across the days of a multi-day storm (a multi-period allocation).
- Extend to day 2-3 with a longer-range forecast model.
- Run at service-center or feeder level with utility data; add vegetation
  and asset-age features.
- On Databricks: rewrite the silver layer as a Lakeflow declarative pipeline
  with expectations; schedule daily scoring from the latest HRRR run.

## Author

Dr. Thomas Ako · [thomasako.github.io](https://thomasako.github.io)

## Data credits

EAGLE-I: Brelsford et al. (2024), *Scientific Data* 11, 271, ORNL / DOE CESER.
NOAA HRRR and GHCN-Daily via the AWS Open Data Sponsorship Program.
US Census Bureau gazetteer and cartographic boundary files.
