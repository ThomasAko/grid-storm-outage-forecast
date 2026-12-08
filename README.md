# Storm outage forecasting and crew allocation

**Tomorrow's storm: how bad will it be in each county, and where should a
limited pool of repair crews go today?**

An end-to-end data science project for the power & utilities sector. US
county-level power outage records from the Department of Energy are joined
with the **weather forecasts the National Weather Service actually issued
the day before** to forecast, for every county, how severe tomorrow's
outages will be and how many customer-hours of interruption to expect. An
**optimiser** then turns the forecast into a crew allocation under a fixed
regional budget, and its value is measured in dollars against a simple wind-threshold
rule and against perfect foresight, over a whole year and storm by storm.

**Status:** runs end to end on Databricks Free Edition. Version 2 trains on
2020-2022, validates on 2023 and is tested once on all of 2024, with
out-of-sample replays of Hurricanes Ida, Ian, Beryl, Helene and Milton.
Results in [section 6](#6-answers-to-the-business-questions).

Built with **PySpark**, **Spark ML**, **SQL** and **MLflow**; one codebase
deploys to **Databricks** (Asset Bundle, Unity Catalog, Delta Lake) or to
**AWS** (Glue, Athena, Step Functions, Lambda) with Terraform.

![Pipeline](docs/images/pipeline.png)

| | |
|---|---|
| Client | Regional mutual-assistance group or multi-state utility sharing a limited pool of line crews |
| Decision | Where to pre-stage crews for tomorrow, decided when the afternoon forecast arrives |
| Data | EAGLE-I outages 2020-2024 (130 M raw records); NOAA HRRR forecasts (AWS Open Data); NOAA GHCN-Daily; Census county boundaries |
| Techniques | Large-scale cleaning; byte-range GRIB2 ingestion and grid-to-county spatial aggregation; leakage-safe features; ordinal severity model from binary GBTs; hurdle model for customer-hours with smearing correction; calibration; resource allocation (exact greedy for concave returns); time-based validation; sensitivity analysis; out-of-sample storm replays |
| Databricks | Asset Bundles, serverless jobs, Unity Catalog (bronze/silver/gold, volume, model registry), Delta Lake (liquid clustering, CHECK constraints), MLflow, Databricks SQL views, what-if notebook |
| AWS | Glue (PySpark), S3, Glue Data Catalog, Athena, Step Functions, Lambda, Terraform |

**In plain words:** every afternoon, a utility has to decide where to send
its repair crews before tomorrow's weather hits. This project takes five
years of government outage records and the weather forecasts that were
actually issued the day before, learns which forecasts led to which
outages, and then recommends how many crews to send to each county.
Compared with a simple rule, "send crews where the wind will be strongest",
the recommendation finds the damaged counties far more reliably and turns
that rule's large loss into a small gain; it still leaves most of the
possible value on the table, and the README says why.

## 1. Business questions

1. **Severity:** which counties face an outage event tomorrow, and how bad
   (minor, moderate, major, severe)?
2. **Impact:** how many customer-hours of interruption should each county expect?
3. **Allocation:** with a fixed number of crews per region, where should they go?
4. **Value:** how much better than a simple wind-threshold rule, under the client's own
   cost assumptions, and how close to perfect foresight?
5. **Proof:** how would it have done on Ida, Ian, Beryl, Helene and Milton?

Before answering them, the analysis checks the data itself: are the records
clean, do the worst days match storms everyone remembers, and where and when
is the outage burden concentrated? Each question is a SQL query in
`sql/analysis/`; section 6 answers all of them with the results of the run.

Framing, crew benefit model, assumptions and limits:
[docs/business_case.md](docs/business_case.md).

## 2. Key terms

| Term | Meaning |
|---|---|
| **DOE** | US Department of Energy |
| **ORNL** | Oak Ridge National Laboratory, a DOE laboratory |
| **EAGLE-I** | ORNL's outage monitoring system. It collects, every 15 minutes, how many customers are without power in each US county, from utilities' public outage maps. |
| **NOAA** | National Oceanic and Atmospheric Administration; runs the National Weather Service |
| **HRRR** | High-Resolution Rapid Refresh, NOAA's main short-range weather forecast model: a 3 km grid over the continental US, a new run every hour. Each run forecasts every hour ahead, up to 18 or 48 hours. Its archive is public on AWS. |
| **18Z run** | The forecast run started at 18:00 UTC (noon Central standard time). Its forecasts are available by about 1:30-2 pm Central, in time for an afternoon staging decision for the next day. |
| **GRIB2** | The binary file format weather centres use for gridded forecasts; one HRRR file holds about 170 weather fields for one forecast hour |
| **GHCN-Daily** | Global Historical Climatology Network: daily observations (rain, snow, temperature) from weather stations |
| **FIPS code** | The 5-digit Census code that identifies a US county (state 2 digits + county 3) |
| **Customer** | An electricity account (a home or a business), the unit utilities report outages in; not a person |
| **Customer-hours** | Customers without power × hours without power. 10,000 customers out for 3 hours = 30,000 customer-hours. The usual measure of outage impact. |
| **SAIDI** | System Average Interruption Duration Index: total customer-minutes without power in a year divided by the number of customers, i.e. how long the average customer was without power. The standard reliability figure utilities report to regulators; section 6.2's "hours without power per customer" is the same idea per state and month. |
| **Crew, pre-staging** | A line crew is a team with a bucket truck that repairs lines. Pre-staging moves crews to where damage is expected before the storm arrives, so repairs start sooner. |
| **Mutual assistance** | The arrangement under which utilities lend each other crews after big storms |
| **Census division** | One of nine groups of states (e.g. South Atlantic, West South Central); used here as the region sharing one crew pool |
| **Gust rule** | A simple baseline: stage crews wherever the forecast peak gust exceeds a threshold. Utilities actually combine meteorologists, vendor forecasts, experience and, at larger ones, their own outage models; this project does not compare against those. |
| **PR-AUC** | Area under the precision-recall curve. For rare events it measures how well a ranking puts the real events at the top; a random ranking scores the event rate. |

Assumptions that are mine, not industry facts: severity thresholds
(1k / 5k / 25k / 100k customers out), crew pools per Census division, the
crew benefit curve and all cost figures (section 6.6), and the gust rule as
the baseline.

## 3. The data

### What the raw data looks like

**EAGLE-I outages** (one row per county per 15-minute collection run, only
when at least one customer is out; 2020-2024: **129,970,469 rows**):

| fips_code | county | state | customers_out | run_start_time (UTC) |
|---|---|---|---|---|
| 01009 | Blount | Alabama | 160 | 2022-01-01 00:00:00 |
| 04019 | Pima | Arizona | 1,081 | 2022-01-01 00:00:00 |
| 02090 | Fairbanks North Star | Alaska | 53 | 2022-01-01 00:00:00 |

A county with no row at a given time had nobody out, unless the collector
itself was down. EAGLE-I also publishes the modelled number of customers in
each county, used to size counties and to catch impossible readings.

**HRRR forecasts**: for every day, the 18Z run of the day before, forecast
hours 12 to 36 (the next local day). Only the fields needed are downloaded,
by byte range, from each GRIB2 file: surface wind gust, 10 m wind,
rainfall, freezing rain, snowfall, storm rotation (updraft helicity) and
temperature. Each of the ~1.9 million grid points is assigned to the county
it falls in, and each county-day is summarised into 16 numbers, for example:

| fips | date | fc_gust_max (m/s) | fc_gust_frac20 | fc_prcp_max (mm) | fc_snow_max (mm) | fc_uh_max | fc_hours |
|---|---|---|---|---|---|---|---|
| 13279 (Toombs, GA) | 2023-03-18 | 12.3 | 0.00 | 54.2 | 0 | 29.5 | 9 |
| 35033 (Mora, NM) | 2023-03-18 | 8.9 | 0.00 | 26.6 | 379 | 0.2 | 9 |

`fc_hours` = 9 because this run reads every third forecast hour (12, 15, ...,
36) to stay within Free Edition compute; `fc_gust_frac20` is the share of the
county's grid points with gusts of 20 m/s (45 mph) or more.

**GHCN-Daily** station observations, linked to every county within 60 km
(438,116 county-station links), add rain and snow already on the ground up
to two days before the forecast day.

### How it was cleaned

| Step | Rule | Result |
|---|---|---|
| 1. Unify schemas | The count column is `sum` in some years and `customers_out` in others; all columns read as text and mapped to one schema | one bronze table, 129,970,469 rows |
| 2. Parse | Rows whose count, county code or timestamp cannot be read, and negative counts, are dropped. FIPS codes that lost their leading zero (`1009`) are repaired (`01009`) | 3,206,258 rows dropped, all in 2020 (2,101,520) and 2021 (1,104,738): every one has a blank count (see below) |
| 3. Duplicates | Keep the highest reading per county and run | none found |
| 4. Impossible counts | More customers out than 105% of the county's customers | 108,252 rows dropped |
| 5. Unknown counties | Codes that match no Census county | 569,448 rows dropped |
| 6. Local days | UTC timestamps shifted to each county's local standard time (from its longitude) | crews and weather work in local days |
| 7. Collection gaps | A day where fewer than 80% of the 96 runs were collected nationally looks like "no outages" everywhere; such days are excluded | |
| 8. Daily summary | Per county and day: peak customers out at once, and customer-hours (customers out × 0.25 h, summed over runs) | 4,046,519 county-days with an outage |

![Data cleaning](docs/images/data_cleaning.png)

The 15-minute silver table keeps **126,086,511 rows** (97% of the raw data).
Rows removed per year (`sql/analysis/01_data_quality.sql`):

| Year | Raw rows | Unparseable or negative | Impossible counts | Unknown county | Removed |
|---|---|---|---|---|---|
| 2020 | 25,545,517 | 2,101,520 | 18,559 | 100,055 | 8.7% |
| 2021 | 24,826,102 | 1,104,738 | 20,350 | 97,510 | 4.9% |
| 2022 | 25,796,465 | 0 | 18,350 | 115,928 | 0.5% |
| 2023 | 26,101,051 | 0 | 11,527 | 115,351 | 0.5% |
| 2024 | 27,701,334 | 0 | 39,466 | 140,604 | 0.7% |

**The blank counts of 2020-2021.** In those two years 2-14% of rows each
month carry a county and a time but no count; from 2022 there are none. They
are spread over nearly every collection run and county, so they are not
collector outages. Where a blank sits between readings of the same county,
filling it with the average of its neighbours would add 9.0 M customer-hours
in 2020 and 8.2 M in 2021, 0.7% and 0.6% of the totals kept (median filled
value: 3 customers). About 70% of the blanks have no reading on either side
and cannot be estimated: they look like utilities that reported their
customers but not their outages for a while. Those county-days count as
outage-free in the training years, a source of label noise; the 2023
validation and 2024 test years are not affected.

### From records to a modelling table

Every county that EAGLE-I monitors (3,081 of 3,221 Census counties) gets one
row per day from the date it first appears, and a day without outage rows
counts as zero: **5,554,202 county-days** in 2020-2024, of which 4-5% had
at least 1,000 customers out at once. The split is by time, never at
random:

| Split | Years | County-days | Used for |
|---|---|---|---|
| Train | 2020-2022 | 3,306,185 | Fitting the models |
| Validation | 2023 | 1,123,519 | Tuning the gust rule, calibrating forecast totals |
| Test | 2024 | 1,124,498 | Reported once |

Each row holds only what a planner knows at about 2 pm the day before: the
HRRR forecast for the day, observed weather and outages up to two days before
(yesterday's are not complete yet), and the county's size, density, location
and season. Column definitions: [docs/data_dictionary.md](docs/data_dictionary.md).

## 4. The data science problem

- **Unit:** county × day. **Decision time:** about 1:30-2 pm Central the day
  before, when the 18Z HRRR run is published.
- **Targets:** severity level 0-4 by peak customers out at once (0 none,
  1 minor ≥ 1,000, 2 moderate ≥ 5,000, 3 major ≥ 25,000, 4 severe ≥ 100,000)
  and customer-hours.
- **Severity model:** four gradient-boosted tree (GBT) classifiers estimate
  P(level ≥ 1), ..., P(level ≥ 4), forced to be consistent (P(≥ 3) can never
  exceed P(≥ 2)). Quiet days are subsampled to 20% in training and weighted
  back up.
- **Size model:** a hurdle model. P(level ≥ 1) says whether there is an
  event; a GBT regressor on log customer-hours, fitted on event days, says
  how big; a smearing correction undoes the bias of the log scale. Together:
  expected customer-hours per county-day.
- **Decision:** within each Census division and day, crews go one at a time
  to the county where the next crew avoids the most expected outage cost,
  until no crew pays for itself or the pool is empty. Because each extra crew
  in a county helps less than the one before, this greedy rule is exactly
  optimal (tested against brute force).
- **Baselines:** the gust rule (threshold tuned on 2023 for the best net
  value, which is generous to it), county history (each county's average for
  the month), no pre-staging, and perfect foresight (an upper bound).

## 5. Pipeline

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
| `clean_outages` | Bronze to silver: the cleaning steps in section 3. |
| `build_weather` | Observed GHCN-Daily weather per county-day (stations linked to counties with a grid-bucketed spatial join). |
| `build_forecasts` | For every day, reads only the needed fields of the 18Z HRRR run from the day before (HTTP range requests guided by the `.idx` index files), decodes GRIB2 on Spark workers, and summarises the grid points inside each county polygon. Incremental: an interrupted run resumes; missing or damaged forecast hours in NOAA's archive are skipped. |
| `build_features` | County × day panel with severity, customer-hours and leakage-safe features. |
| `train_model` | Five Spark ML GBT models; predictions, metrics, level confusion matrix; MLflow tracking and Unity Catalog model registry. |
| `allocate_crews` | Calibrates forecast totals on the validation year, then optimises crews per division-day for the model, county history and perfect foresight, and runs the gust rule at 11 thresholds; 72 cost scenarios. |
| `case_studies` | Replays the named storms out of sample: forecast accuracy, counties found, crews placed, net value per policy. |
| `publish` | Analysis SQL as gold views (Databricks) and `reports/summary.json`. |

Architecture, tables and cost: [docs/architecture.md](docs/architecture.md).
Databricks specifics: [docs/databricks.md](docs/databricks.md).

## 6. Answers to the business questions

Two runs, both on Databricks Free Edition. Version 1 was a quick demo-scale
run; its weaknesses set the scope of version 2. Everything below is version
2 unless marked. Every number comes from the run (`reports/summary_v2.json`
and the `v_*` SQL views); full tables in `reports/RESULTS_v2.md`.

| | Version 1 (demo) | Version 2 |
|---|---|---|
| Training | 2023 | 2020-2022 (Laura, Ida, Ian) |
| Validation (tuning, calibration) | Jan-Jun 2024 | 2023 |
| Test (reported once) | Jul-Dec 2024 | All of 2024 |
| Storm replays | Beryl, Helene, Milton | Ida, Ian, Beryl, Helene, Milton |
| Weather forecast | HRRR 18Z run of the day before, every 3rd forecast hour | same |

### 6.1 Do the worst days match known storms? (`02_worst_days_national`)

Yes, which also confirms that EAGLE-I timestamps are UTC and the cleaning
kept the real events. The ten worst days nationally, 2020-2024:

| Date | Customer-hours | Counties moderate or worse | Event on that date |
|---|---|---|---|
| 2021-02-16 | 90.3 M | 182 | February 2021 winter storm, Texas (Uri) |
| 2021-02-15 | 71.1 M | 156 | same |
| 2024-09-27 | 68.4 M | 235 | Hurricane Helene |
| 2020-08-05 | 66.4 M | 96 | Tropical Storm Isaias |
| 2021-02-17 | 65.4 M | 122 | February 2021 winter storm |
| 2024-10-10 | 61.1 M | 45 | Hurricane Milton |
| 2024-09-28 | 53.2 M | 144 | Hurricane Helene |
| 2022-09-29 | 51.1 M | 44 | Hurricane Ian |
| 2020-10-29 | 47.5 M | 129 | Hurricane Zeta |
| 2022-09-30 | 47.4 M | 70 | Hurricane Ian |

The event names are matched by date; they are not in the data. The worst
day is not a hurricane: the Texas winter storm included rotating outages
ordered by the grid operator, which look like storm damage in the data.

### 6.2 Where and when is the burden concentrated? (`03_state_month_burden`)

![Worst state-months](docs/images/state_month_burden.png)

Hours without power per customer in an average year, by state and month.
Hurricane season dominates on the Gulf coast and in Puerto Rico, but Maine's
worst months are December and April, and Texas appears in February.

### 6.3 Is the forecast gust enough on its own? (`04_forecast_gust_vs_severity`)

![Forecast gust vs severity](docs/images/gust_vs_severity.png)

The share of county-days with an outage climbs with the forecast gust, but
even above 30 m/s (67 mph) only 1.4% of county-days reach major. A rule that
stages crews on wind alone sends most of them to counties that keep their
power. This is why the gust rule loses money in 6.6.

### 6.4 Severity: which counties, and how bad? (`05_model_vs_baselines`, `06_severity_confusion`, `07_lift_by_decile`)

![PR-AUC by level](docs/images/pr_auc_v2.png)

| Method | Minor+ (≥ 1k out) | Moderate+ (≥ 5k) | Major+ (≥ 25k) | Severe (≥ 100k) |
|---|---|---|---|---|
| **Model (HRRR forecast + history)** | **0.384** | **0.200** | **0.148** | **0.185** |
| County history | 0.185 | 0.053 | 0.014 | 0.004 |
| Forecast peak gust | 0.079 | 0.022 | 0.009 | 0.005 |
| Base rate (random ranking) | 0.045 | 0.0065 | 0.0007 | 0.0001 |

PR-AUC on the 2024 test year. The model beats both rules of thumb at every
level, by 2x (minor) to more than 10x (major and severe). Severe county-days
are rare, about one in ten thousand, so that column rests on 111 events.

![Lift by decile](docs/images/lift_by_decile.png)

As a ranking, the model is strong: the 10% of county-days it rates riskiest
hold **73%** of all 2024 customer-hours and **89%** of the major-or-worse
county-days; its riskiest 1% alone hold 46% of customer-hours (gust ranking
14%, county history 21%).

![Confusion matrix](docs/images/severity_confusion.png)

As a single "most likely level", it is cautious: most real events are
labelled one or two levels too low, because on any given day an event
remains less likely than not. The crew optimiser therefore uses the full
probabilities and expected customer-hours, not this label.

### 6.5 Impact: how many customer-hours? (`10_named_storms`)

![Storm size](docs/images/storm_size.png)

Over the whole test year, forecast customer-hours add up to 51% of the
actual total (version 1: 31%); before allocating, forecasts are scaled by a
factor fitted on the validation year (1.56). Storm by storm the picture is
uneven: Milton's size was forecast at two thirds of the real figure, but
Ida, Ian and Beryl at 3-5%. Tree models cannot predict beyond what they saw
in training, and three years hold only a handful of storms this large.

### 6.6 Allocation and value (`08_crew_allocation_value`, `09_sensitivity`)

![Allocation value](docs/images/allocation_value_v2.png)

| Policy | Crew-days | Customer-hours avoided | Net value | Share of perfect foresight |
|---|---|---|---|---|
| Perfect foresight | 41,066 | 122.0 M | $604.1 M | 100% |
| **Model** | 25,602 | 39.8 M | **$14.4 M** | **2%** |
| No pre-staging | 0 | 0 | $0 | 0% |
| Gust rule (≥ 36 m/s, tuned on 2023) | 20,400 | 4.0 M | -$266.1 M | -44% |
| County history | 46,908 | 25.6 M | -$447.1 M | -74% |

With 100 crews per Census division per day over 2024, the model is the only
policy that beats staging nothing. It still captures only 2% of the value
perfect foresight shows is there: false alarms on ordinary days cancel most
of what it earns during storms. The validation year tells the same story
(model +$3.9 M, 0.7% of perfect; gust rule -$271 M).

#### The 72 cost scenarios

Every dollar figure depends on four numbers nobody outside a utility knows
well, so the allocation is re-run under every combination of:

| Assumption | Values tested | Default |
|---|---|---|
| Crews per Census division per day (the budget) | 25, 50, 100, 200 | 100 |
| Cost of one crew for one day | $7,500, $15,000, $30,000 | $15,000 |
| Value of one customer-hour avoided | $5, $10, $25 | $10 |
| Largest share of a county's customer-hours that pre-staging can avoid | 15%, 30% | 30% |

4 × 3 × 3 × 2 = 72 scenarios, each scored on the full 2024 test year
(`sql/analysis/09_sensitivity.sql`).

![Sensitivity](docs/images/sensitivity.png)

**The model beats the gust rule in all 72**, by $29 M to $1,457 M. This is
the claim that does not depend on the assumptions.

![Sensitivity grid](docs/images/sensitivity_grid.png)

**Whether staging pays at all does depend on them.** The model comes out
ahead of staging nothing in 40 of the 72 scenarios; the gust rule in 1. What
decides it is the ratio between the two prices: a staged crew has to avoid
crew cost ÷ value per customer-hour customer-hours to pay for itself (1,500
at the defaults, 6,000 at $30,000 and $5). When an hour without power is
worth a lot relative to a crew ($25 per customer-hour), the model is positive
in every scenario, up to +$1.3 B. When crews are expensive relative to it
($30,000 and $5 or $10), no scenario is positive. At $30,000 and $5 a crew would
have to avoid 6,000 customer-hours, more than the 5,000 one crew can, so no
crew can ever pay: the model, like perfect foresight, stages nothing and
scores exactly $0, while the gust rule, which ignores costs, loses $444 M.

The crew budget hardly matters to the sign: the model is positive in 10 of
the 18 scenarios at each budget, because the optimiser stops sending crews
once the next one would not pay for itself. The achievable speed-up matters
more (positive in 24 of 36 scenarios at 30%, 16 of 36 at 15%).

For a client this is the useful output: plug in their crew rate and their
estimate of what an hour of outage costs their customers, and the table
says whether forecast-driven pre-staging pays, and how much better it is
than a wind threshold.

**Dollar values rest on illustrative cost assumptions**, not utility data:
$15,000 per crew-day, $10 per customer-hour avoided, up to 5,000
customer-hours avoided per staged crew, at most 30% of a county's
customer-hours avoidable. Re-run them with a client's numbers using
`scripts/what_if.py` or the Databricks `notebooks/what_if_crew_budget`
notebook.

### 6.7 Proof on named storms (`10_named_storms`)

![Storm replays](docs/images/storm_replays_v2.png)

| Storm | Model used | Actual customer-hours | Forecast customer-hours | Top-20 worst counties found (model / gust rule) | Net value: model / gust rule / perfect |
|---|---|---|---|---|---|
| Ida (2021) | retrained without 2021 | 88.8 M | 4.7 M | 12 / 15 | $4.5 M / $2.9 M / $19.9 M |
| Ian (2022) | retrained without 2022 | 145.3 M | 5.1 M | 11 / 16 | $6.8 M / $6.1 M / $13.5 M |
| Beryl (2024) | main model | 114.7 M | 3.4 M | 13 / 12 | $3.2 M / $3.3 M / $10.2 M |
| Helene (2024) | main model | 144.9 M | 31.7 M | 3 / 0 | $6.8 M / $1.4 M / $19.2 M |
| Milton (2024) | main model | 136.9 M | 90.8 M | 13 / 16 | $10.8 M / $4.4 M / $13.3 M |

All five are out of sample. On four storms the model's allocation is worth
more than the gust rule's, and on Beryl they are level; it captures 23%
(Ida) to 81% (Milton) of the perfect-foresight value. The gust rule often
names more of the worst-hit counties, but it also sends crews to many
counties that stay up; the model sends crews in proportion to expected
damage. Helene did its worst damage far inland (Georgia, the Carolinas, the
southern Appalachians), and every method missed most of those counties.

### 6.8 What it looks like on the day (`11_daily_watchlist`)

The ranked list a storm manager would have seen on the afternoon of 25
September 2024 for the next day, as Helene approached Florida (top 6 of the
national list):

| County | Expected customer-hours | P(major or worse) | Forecast gust (m/s) | Crews recommended | Actual level | Actual customer-hours |
|---|---|---|---|---|---|---|
| Hillsborough, FL | 1.65 M | 0.96 | 29.9 | 32 | major | 0.48 M |
| Pinellas, FL | 1.00 M | 0.95 | 29.4 | 18 | severe | 1.44 M |
| Manatee, FL | 0.73 M | 0.90 | 29.5 | 13 | major | 0.31 M |
| Sarasota, FL | 0.58 M | 0.93 | 28.4 | 10 | major | 0.48 M |
| Pasco, FL | 0.20 M | 0.87 | 30.1 | 3 | major | 0.43 M |
| Polk, FL | 0.17 M | 0.43 | 25.8 | 3 | moderate | 0.06 M |

### 6.9 What version 2 changed compared with version 1

| Measure | Version 1 | Version 2 |
|---|---|---|
| PR-AUC, major+ / severe | 0.037 / 0.014 | 0.148 / 0.185 |
| Customer-hours in the model's riskiest 1% of county-days | 34% | 46% |
| Forecast / actual customer-hours, whole test period | 0.31 | 0.51 |
| Model's net value, share of perfect foresight | -3% | +2% |
| Model's net value on Beryl / Helene / Milton | $1.7 M / $5.4 M / $1.5 M | $3.2 M / $6.8 M / $10.8 M |

The two test periods differ (half a year against a full year), so compare
rates and shares, not dollar totals. Training on three years that include
Laura, Ida and Ian mostly improved the rare, high-severity end, which is
where crew staging pays.

### Next modelling steps

- Fewer false alarms: stage crews only above a minimum forecast
  probability, tuned on validation.
- Storm size: a separate model for tropical-storm days, with features from
  the National Hurricane Center's forecast track.
- Inland flooding (Helene): forecast rainfall over several days, and terrain.
- The full August 2018-2024 window with every forecast hour (bundle target
  `full`), on a paid workspace.

To reproduce version 2: `databricks bundle deploy -t free --var years=2020-2024
--var start_date=2020-01-01 --var valid_start=2023-01-01
--var test_start=2024-01-01 --var events=""`, then `databricks bundle run`.

## 7. Run it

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
databricks bundle deploy -t full     # trial or paid workspace; -t free on Free Edition (see section 6)
databricks bundle run    -t full storm_outage_pipeline
```

### AWS (Glue + Athena)

```bash
scripts/deploy.sh -var budget_email=you@example.com
scripts/run_pipeline.sh
scripts/teardown.sh
```

## 8. Repository layout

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

## 9. Limitations and next steps

- Fewer false alarms and better storm-size forecasts (section 6).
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
