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

**Status:** runs end to end on Databricks Free Edition. Version 2 trains on
2020-2022, validates on 2023 and tests on all of 2024, with out-of-sample
replays of Hurricanes Ida, Ian, Beryl, Helene and Milton. Version 1, a
smaller demo run, and what changed between them are in
[section 5](#5-results). The pipeline is built for the full August 2018-2024
window (target `full`).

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

Two runs, both on Databricks Free Edition. Version 1 was a quick demo-scale
run; its weaknesses set the scope of version 2. Every number below comes from
the run's `summary.json` (kept in `reports/summary_v1.json` and
`reports/summary_v2.json`; full tables in `reports/RESULTS_v1.md` and
`reports/RESULTS_v2.md`).

| | Version 1 (demo) | Version 2 |
|---|---|---|
| Training | 2023 | 2020-2022 (Laura, Ida, Ian) |
| Validation (tuning, calibration) | Jan-Jun 2024 | 2023 |
| Test (reported once) | Jul-Dec 2024 | All of 2024 |
| Storm replays | Beryl, Helene, Milton | Ida, Ian, Beryl, Helene, Milton |
| Weather forecast | HRRR 18Z run of the day before, every 3rd forecast hour (12, 15, ..., 36) | same |
| Counties | All US counties monitored by EAGLE-I | same |

The two test periods differ (half a year vs a full year), so compare
rates and shares between versions, not dollar totals.

### Version 2: the forecast ranks risk far better than current practice

PR-AUC on the 2024 test year (higher is better; a random ranking scores the
base rate):

| Method | Minor+ (>= 1k out) | Moderate+ (>= 5k) | Major+ (>= 25k) | Severe (>= 100k) |
|---|---|---|---|---|
| **Model (HRRR forecast + history)** | **0.384** | **0.200** | **0.148** | **0.185** |
| Forecast peak gust | 0.079 | 0.022 | 0.009 | 0.005 |
| County history | 0.185 | 0.053 | 0.014 | 0.004 |
| Base rate | 0.045 | 0.0065 | 0.0007 | 0.0001 |

- The model beats both rules of thumb at every level, by 2x (Minor+) to more
  than 10x (Major+ and Severe). Severe county-days are rare (about 0.01% of
  county-days), so that last column rests on few events.
- The 1% of county-days the model rates riskiest hold **46%** of all
  customer-hours of interruption, against 14% for the forecast-gust ranking
  and 21% for county history.

### Version 2: crew allocation (illustrative costs)

2024, 100 crews per Census division per day:

| Policy | Crew-days | Customer-hours avoided | Net value | Share of perfect foresight |
|---|---|---|---|---|
| Perfect foresight | 41,066 | 122.0 M | $604.1 M | 100% |
| **Model** | 25,602 | 39.8 M | **$14.4 M** | **2%** |
| No pre-staging | 0 | 0 | $0 | 0% |
| Gust rule (>= 36 m/s, tuned on validation) | 20,400 | 4.0 M | -$266.1 M | -44% |
| County history | 46,908 | 25.6 M | -$447.1 M | -74% |

- The model is the only policy that beats staging nothing over the year, and
  it beats the gust rule in **all 72** cost scenarios tested (crew budget,
  crew cost, value per customer-hour, achievable speed-up), so the comparison
  with today's practice does not hinge on the assumed costs.
- It still captures only 2% of the value perfect foresight shows is there:
  false alarms on ordinary days cancel most of what it earns during storms.

### Version 2: named storms, all out of sample

| Storm | Model used | Actual customer-hours | Top-20 worst counties found (model / gust rule) | Net value: model / gust rule / perfect |
|---|---|---|---|---|
| Ida (2021) | retrained without 2021 | 88.8 M | 12 / 15 | $4.5 M / $2.9 M / $19.9 M |
| Ian (2022) | retrained without 2022 | 145.3 M | 11 / 16 | $6.8 M / $6.1 M / $13.5 M |
| Beryl (2024) | main model | 114.7 M | 13 / 12 | $3.2 M / $3.3 M / $10.2 M |
| Helene (2024) | main model | 144.9 M | 3 / 0 | $6.8 M / $1.4 M / $19.2 M |
| Milton (2024) | main model | 136.9 M | 13 / 16 | $10.8 M / $4.4 M / $13.3 M |

- The model's allocation is worth more than the gust rule's on four of the
  five storms and level on Beryl, capturing 23% (Ida) to 81% (Milton) of the
  perfect-foresight value.
- The gust rule often names more of the worst-hit counties (Ida, Ian,
  Milton) but spends crews on many counties that stay up; the model spreads
  crews in proportion to expected damage.
- Helene did its worst damage far inland (Georgia, the Carolinas, the
  southern Appalachians); every method still misses most of those counties.

### What version 2 changed compared with version 1

| Measure | Version 1 | Version 2 |
|---|---|---|
| PR-AUC, Major+ / Severe | 0.037 / 0.014 | 0.148 / 0.185 |
| Customer-hours in the model's top 1% of county-days | 34% | 46% |
| Predicted / actual customer-hours, whole test period | 0.31 | 0.51 |
| Model's net value, share of perfect foresight | -3% | +2% |
| Model's net value on Beryl / Helene / Milton | $1.7 M / $5.4 M / $1.5 M | $3.2 M / $6.8 M / $10.8 M |
| Helene's top-20 counties found by the model | 2 | 3 |

Training on three years that include Laura, Ida and Ian mostly improved the
rare, high-severity end: the levels that matter for crew staging. Totals are
still underestimated by about half, and the false-alarm cost is still almost
as large as the storm-day value.

Dollar values rest on **illustrative** cost assumptions (`$15,000` per
crew-day, `$10` per customer-hour avoided, up to 5,000 customer-hours avoided
per crew, at most 30% of a county's customer-hours avoidable), not utility
data. Re-run them with a client's numbers using `scripts/what_if.py` or the
Databricks `notebooks/what_if_crew_budget` notebook.

### Next modelling steps

- Fewer false alarms: stage crews only above a minimum forecast probability,
  tuned on validation.
- Storm size: a separate model for hurricane and tropical-storm days, with
  features from the National Hurricane Center's forecast track.
- Inland flooding (Helene): add forecast rainfall totals over several days
  and terrain.
- The full August 2018-2024 window with every forecast hour (bundle target
  `full`), on a paid workspace.

To reproduce version 2: `databricks bundle deploy -t free --var years=2020-2024
--var start_date=2020-01-01 --var valid_start=2023-01-01
--var test_start=2024-01-01 --var events=""`, then `databricks bundle run`.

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

- Fewer false alarms and better storm-size forecasts (section 5).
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
