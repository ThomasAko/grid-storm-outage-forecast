# Business case: where to send a limited pool of repair crews before a storm

## The client and the decision

A regional mutual-assistance group, or a utility operating across several
states, shares a limited pool of line crews. The afternoon before a forecast
storm, its operations team decides **how many crews to pre-stage in which
counties**.

- Too few crews, or crews in the wrong place: restoration starts late,
  customers stay without power longer, and the utility faces regulators and
  the press.
- Too many crews, or crews where nothing breaks: the utility pays for crews,
  trucks, lodging and overtime and gets nothing back.
- Crews are finite. Sending them to one county means not sending them to
  another, and calling in outside crews later costs more.

Today the call is usually made by storm managers using the weather forecast
and rules of thumb such as "stage crews where forecast gusts exceed X".

## Business questions

1. **Severity:** which counties face an outage event tomorrow, and how severe
   will it be (minor, moderate, major, severe)?
2. **Impact:** how many customer-hours of interruption should each county
   expect, the quantity that drives both crew workload and cost?
3. **Allocation:** with a fixed number of crews per region, where should they
   go to avoid the most outage cost net of crew cost?
4. **Value:** how much better is that than today's wind rule under the
   client's own cost assumptions, and how close to the best possible
   (perfect foresight)?
5. **Proof:** how would it have performed on named storms the client
   remembers: Ida (2021), Ian (2022), Beryl, Helene and Milton (2024)?

## From business questions to a data science problem

| Business term | Definition used |
|---|---|
| Unit | county x local day |
| Decision time | about 1:30-2 pm Central on the day before, when NOAA's 18Z HRRR run is published |
| Weather information | the **real archived HRRR forecast** for the day (18Z run, forecast hours 12-36), not observed weather; observed weather (GHCN) only up to two days before |
| Outage history | complete days only: up to two days before |
| Severity level | peak customers out at the same time: 0 none, 1 Minor >= 1,000, 2 Moderate >= 5,000, 3 Major >= 25,000, 4 Severe >= 100,000. Absolute counts, because crew workload grows with customers out, not with the share of a county affected. Configurable. |
| Customer-hours | sum over the day of customers out x time out |
| Models | four gradient-boosted tree classifiers for P(level >= k) (an ordinal model built from binary ones), one gradient-boosted regressor for customer-hours on event days; combined into a probability for each level and expected customer-hours |
| Crew pool | a fixed number of crews per Census division per day, the stand-in for a regional mutual-assistance group |
| Recommendation | crews per county, from an optimiser that maximises expected avoided outage cost minus crew cost within the pool; it stages nothing when no crew would pay for itself |
| Validation | by time, never at random. Full target: train August 2018-2021, validate 2022, test 2023-2024. Version 2 run (Free Edition): train 2020-2022, validate 2023, test 2024. Test reported once. |
| Baselines | wind rule (threshold tuned on the validation year for the best net value, which is generous to it), county history, perfect foresight (upper bound), no pre-staging |
| Technical metrics | PR-AUC per severity level (events are rare), share of all customer-hours caught in the top 1% of county-days, predicted vs actual totals, predicted vs actual level matrix |
| Business metric | net value of each allocation policy on the test years, and as a share of perfect foresight |

### Why HRRR, and what it limits

HRRR is NOAA's hourly 3 km forecast model. Its archive on AWS goes back to
2014, but runs long enough to cover the whole next day (36 hours) only start
in July 2018, so modelling starts in August 2018. Using real forecasts means
the measured accuracy is what an operations team would actually have had;
the earlier version of this project used observed weather, which flatters
the model.

Day 2 and day 3 forecasts would need another model (HRRR runs reach 48
hours only from December 2020, and not every hour); the decision supported
here is the day-ahead one.

## Crew benefit model

For a county with customer-hours CH, pre-staging x crews avoids

    A(x) = M * (1 - exp(-a * x / M)),   M = max_speedup * CH

customer-hours. The first crews each avoid about `a` customer-hours; each
extra crew helps less; the total can never exceed `max_speedup` of the
county's customer-hours. Net value = A(x) x value per customer-hour - x x crew
cost. Because this is concave in x and the pool is shared, assigning crews one
at a time to the county with the largest marginal gain is the exact optimum.

With the model's forecast the county either has an outage event (probability
P(level >= 1), then the regressor's customer-hours) or not, and the optimiser
maximises the probability-weighted benefit. A 30% chance of 100,000
customer-hours calls for a different response from a certain 30,000.

Before allocating, forecast customer-hours are scaled so that their total
matches actual customer-hours in the validation year. The optimiser
sends crews in proportion to expected damage, so a forecast that ranks
counties well but is too low overall would under-stage.

### Assumptions (ILLUSTRATIVE, not utility data)

| Parameter | Default | Varied in sensitivity |
|---|---|---|
| Crews per division per day | 100 | 25, 50, 100, 200 |
| Cost per crew-day | $15,000 | $7,500, $15,000, $30,000 |
| Value per customer-hour avoided | $10 | $5, $10, $25 |
| Max share of customer-hours avoidable | 30% | 15%, 30% |
| Customer-hours avoided per crew (while damage is plentiful) | 5,000 | fixed |

The pipeline reports all 72 combinations. A client would replace them with
its own crew rates and an interruption cost estimate (for example from the
DOE/LBNL Interruption Cost Estimate (ICE) calculator), with
`scripts/what_if.py` locally or the `what_if_crew_budget` notebook on
Databricks.

## What the client gets

- A daily watchlist: counties ranked by expected impact, with the probability
  of each severity level and the recommended crews.
- The value of the approach in dollars, compared with what they do today, and
  how that changes under their own cost assumptions.
- Storm-by-storm replays of events their people lived through.

## Limits to state up front

- County is coarser than a utility's operating areas; with utility data the
  same pipeline runs at service-center or feeder level.
- The crew benefit model is a stylised curve, not a simulation of restoration
  logistics. Its parameters should be calibrated with the client's
  restoration records.
- Allocation is day by day; crews staged for a multi-day storm are not
  carried over from one day to the next.
- EAGLE-I covers most but not all customers, coverage grew over the years,
  and outages from planned rotating outages (Texas, February 2021) look like
  storm damage in the data.
- GHCN wind stations are sparse; the forecast now comes from the 3 km HRRR
  grid, which covers every county.
