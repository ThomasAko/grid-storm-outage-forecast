# Data sources and dictionary

## Sources

| Source | What | Access | Licence / citation |
|---|---|---|---|
| EAGLE-I outage records, ORNL / DOE CESER | County customers out every 15 minutes, 2014-2025 | Figshare article 24237376 (`eaglei_outages_YYYY.csv`, `MCC.csv`) | Brelsford et al., *Scientific Data* 11, 271 (2024), doi:10.1038/s41597-024-03095-5 |
| NOAA HRRR | Hourly 3 km weather forecasts (GRIB2); archive since 2014, 36-hour runs since July 2018 | AWS Open Data `s3://noaa-hrrr-bdp-pds`, files `hrrr.YYYYMMDD/conus/hrrr.tHHz.wrfsfcfFF.grib2` + `.idx` | NOAA, public domain |
| NOAA GHCN-Daily | Daily station weather | AWS Open Data `s3://noaa-ghcn-pds/csv/by_year/YYYY.csv`, `ghcnd-stations.txt` | NOAA NCEI, public domain |
| Census county gazetteer (2020) | County centroid and land area | census.gov | Public domain |
| Census cartographic boundaries (2020, 1:500k) | County polygons (HRRR grid points are assigned to the county containing them) | `cb_2020_us_county_500k.zip` | Public domain |

2020 Census files use the pre-2022 Connecticut county codes, as EAGLE-I does.

## Raw-data issues handled

| Issue | Handling | Code |
|---|---|---|
| Customers-out column `sum` in some years, `customers_out` in others | Resolved by candidate list | `clean.standardize_outages` |
| FIPS read as integer (leading zero lost) | Left-pad to 5 digits | `clean.fips5` |
| Duplicate county-run rows | Keep the maximum | `clean.clean_outages` |
| Negative, unparseable, impossible counts | Dropped, counted in `data_quality` | `clean.clean_outages` |
| National collection gaps | Dates with < 80% of the 96 runs removed | `clean.collection_gaps` |
| Rows only exist when customers are out | Panel from each county's first monitored date; missing day = 0 | `features.county_day_panel` |
| UTC timestamps vs local days | Local standard time from county longitude | `clean.clean_outages` |
| Malformed text under ANSI SQL (Databricks, Spark 4) | `try_cast` / `try_to_timestamp`: bad value becomes NULL, job continues | `clean.num`, `clean.ts` |
| HRRR fields renamed or missing across model versions | Each field looked up by pattern in the `.idx`; missing field = NULL | `hrrr.HOURLY_FIELDS` |
| Missing HRRR runs or hours | `fc_hours` records hours found; days without a forecast are excluded from training and scoring | `hrrr.process_run`, `has_forecast` |
| Small counties with no 3 km grid point inside | Nearest grid point to the county | `hrrr.build_county_grid` |
| GHCN quality-flagged values, units | Dropped; scaled to SI | `weather.read_observations` |

EAGLE-I `run_start_time` is treated as UTC; the real run confirms it:
`02_worst_days_national` puts the worst days on known storm dates (README
section 6.1). HRRR `ASNOW` is assumed to be in metres (converted to mm).

## `features` (gold, one row per county-day)

| Column | Meaning |
|---|---|
| `fips`, `state_abbr`, `county_name`, `local_date`, `year`, `split` | Keys; split = train / valid / test |
| `customers` | Modeled electricity customers (EAGLE-I MCC) |
| `peak_out`, `customer_hours` | Peak simultaneous customers out; customer-hours of interruption (target) |
| `severity` | 0-4 from `peak_out`: >= 1,000 / 5,000 / 25,000 / 100,000 (target) |
| `has_forecast` | An HRRR forecast exists for the day |
| `fc_gust_max`, `fc_gust_p90`, `fc_gust_mean` | Forecast peak surface gust in the county (max, 90th percentile and mean over grid points), m/s |
| `fc_gust_frac20`, `fc_gust_frac26` | Share of the county's grid points with forecast gust >= 20 m/s (~45 mph) and >= 26 m/s (~58 mph, the NWS severe-wind threshold) |
| `fc_wind10_max` | Forecast hourly-max 10 m wind, m/s |
| `fc_prcp_mean`, `fc_prcp_max`, `fc_prcp_frac50` | Forecast day rainfall: county mean, max, share of points >= 50 mm |
| `fc_frzr_frac`, `fc_frzr_mean` | Share of points with forecast freezing rain in any hour; ice accumulation (mm, where available) |
| `fc_snow_mean`, `fc_snow_max` | Forecast snowfall, mm |
| `fc_uh_max` | Max 2-5 km updraft helicity (rotating thunderstorms, tornado risk), m2/s2 |
| `fc_t2m_min` | Forecast minimum 2 m temperature, degC |
| `obs_prcp_7d_lag2`, `obs_prcp_30d_lag2`, `obs_snow_depth_lag2` | Observed rain over d-8..d-2 and d-31..d-2; snow depth on d-2 |
| `out_share_lag2`, `cust_hours_7d_lag2`, `minor_days_30d_lag2` | Outage history ending d-2 |
| `log_customers`, `log_density`, `lat`, `lon`, `month`, `doy_sin`, `doy_cos` | County and season |

Added at training time from the training rows only: `county_rate_ge1`,
`county_log_mean_ch`, `clim_log_ch` (county x month climatology). Missing
numeric values are coded -1 (Spark tree models do not accept NaN).

## Gold output tables

| Table | Content |
|---|---|
| `predictions` | P(level >= 1..4), most likely level, customer-hours if an event occurs, expected customer-hours, baselines, actuals |
| `model_metrics`, `severity_confusion`, `feature_importance` | Model evaluation |
| `allocation_scenarios`, `allocation_calibration` | Cost scenarios (illustrative); validation-year calibration factors |
| `allocation_daily`, `allocation_summary` | Realized value per policy per division-day and in total, per scenario |
| `allocation_county` | Recommended crews per county-day (model, wind rule, perfect foresight), default scenario |
| `event_summary`, `event_county` | Named-storm replays |
