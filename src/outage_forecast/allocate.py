"""Crew allocation: turning forecasts into a recommendation of where to send crews.

Problem, for each region (Census division) and day:
    choose whole numbers of crews x_c >= 0 for the counties c in the region
    to maximise   sum_c  V * A_c(x_c)  -  crew_cost * sum_c x_c
    subject to    sum_c x_c <= crews available in the region that day

A_c(x) is the customer-hours of interruption avoided in county c by having
x crews pre-staged there instead of arriving after the storm:
    A_c(x) = M_c * (1 - exp(-a * x / M_c)),   M_c = max_speedup * CH_c
CH_c is the county's customer-hours. The first crews each avoid about `a`
customer-hours (a crew on site a day early restores its first customers a
day sooner); as more crews arrive the remaining avoidable outage shrinks, so
each extra crew helps less, and the total can never exceed `max_speedup` of
the county's customer-hours.

Because the objective is a sum of concave functions of each x_c and there is
one shared budget, adding crews one at a time to the county with the largest
marginal gain is optimal (greedy is exact for separable concave resource
allocation). The optimizer also stops when the next crew would cost more than
it saves, so on quiet days it recommends staging nothing.

Policies compared, all under the same crew budget and scored against what
actually happened (actual customer-hours):
    model        greedy on the model's two-part forecast (probability of an
                 outage event and its customer-hours)
    climatology  greedy on the county's average customer-hours for that month
    wind_rule    today's rule of thumb: counties whose forecast peak gust is at
                 or above a threshold share the crews in proportion to their
                 customers; the threshold is tuned on the validation year
    perfect      greedy on the actual customer-hours (upper bound)
    none         no pre-staging (value 0)

All cost parameters are ILLUSTRATIVE (see config); sensitivity scenarios
re-run everything under other values.
"""
from __future__ import annotations

import heapq
import math
from dataclasses import asdict, dataclass

import numpy as np

WIND_GRID = (14.0, 16.0, 18.0, 20.0, 22.0, 24.0, 26.0, 28.0, 30.0, 33.0, 36.0)  # m/s


@dataclass(frozen=True)
class Scenario:
    scenario_id: int
    crews: int                 # per division per day
    crew_cost: float           # USD per crew-day
    value_per_ch: float        # USD per customer-hour avoided
    max_speedup: float
    ch_avoided_per_crew: float  # customer-hours avoided by one pre-staged crew when damage is plentiful


def default_scenario(cfg) -> Scenario:
    return Scenario(0, int(cfg.crews_per_division), float(cfg.crew_cost_per_day),
                    float(cfg.value_per_customer_hour), float(cfg.max_speedup), float(cfg.ch_avoided_per_crew))


def sensitivity_scenarios(cfg) -> list[Scenario]:
    base = default_scenario(cfg)
    out, i = [base], 1
    for crews in (25, 50, 100, 200):
        for crew_cost in (7_500.0, 15_000.0, 30_000.0):
            for v in (5.0, 10.0, 25.0):
                for s in (0.15, 0.30):
                    sc = Scenario(i, crews, crew_cost, v, s, base.ch_avoided_per_crew)
                    if (crews, crew_cost, v, s) != (base.crews, base.crew_cost, base.value_per_ch, base.max_speedup):
                        out.append(sc)
                        i += 1
    return out


# --------------------------------------------------------------------------
# Core maths (plain numpy, used by Spark's applyInPandas and by the what-if tools)
# --------------------------------------------------------------------------
def avoided(ch: np.ndarray, x: np.ndarray, sc: Scenario) -> np.ndarray:
    m = np.maximum(np.asarray(ch, dtype="float64") * sc.max_speedup, 1e-9)
    return m * (1.0 - np.exp(-sc.ch_avoided_per_crew * x / m))


def greedy(ech: np.ndarray, sc: Scenario, p_event=None, ch_event=None) -> np.ndarray:
    """Optimal integer allocation maximising expected net value.

    With only `ech`, customer-hours are treated as known (used for county
    history and for perfect foresight). With the model's two-part forecast,
    the county has an outage event with probability `p_event` and then
    `ch_event` customer-hours, otherwise the remainder of `ech`; the expected
    benefit is the probability-weighted mix of the two concave curves. A
    mix of concave curves is concave, so greedy stays optimal. This matters:
    a 30% chance of 100,000 customer-hours needs a different response from a
    certain 30,000.
    """
    ech = np.nan_to_num(np.asarray(ech, dtype="float64"), nan=0.0)
    x = np.zeros(ech.size, dtype="int64")
    if ech.size == 0 or sc.crews <= 0:
        return x
    if p_event is None:
        p = np.ones_like(ech)
        hi, lo = ech, np.zeros_like(ech)
    else:
        p = np.clip(np.nan_to_num(np.asarray(p_event, dtype="float64")), 0.0, 1.0)
        hi = np.nan_to_num(np.asarray(ch_event, dtype="float64"))
        lo = np.where(p < 1, np.maximum(ech - p * hi, 0.0) / np.maximum(1 - p, 1e-9), 0.0)
    m_hi = np.maximum(hi * sc.max_speedup, 1e-9)
    m_lo = np.maximum(lo * sc.max_speedup, 1e-9)
    r_hi, r_lo = sc.ch_avoided_per_crew / m_hi, sc.ch_avoided_per_crew / m_lo
    k_hi, k_lo = sc.value_per_ch * p * m_hi, sc.value_per_ch * (1 - p) * m_lo

    def gain(i: int, xi: int) -> float:
        return (k_hi[i] * (math.exp(-r_hi[i] * xi) - math.exp(-r_hi[i] * (xi + 1)))
                + k_lo[i] * (math.exp(-r_lo[i] * xi) - math.exp(-r_lo[i] * (xi + 1))) - sc.crew_cost)

    first = k_hi * (1.0 - np.exp(-r_hi)) + k_lo * (1.0 - np.exp(-r_lo)) - sc.crew_cost
    cand = np.flatnonzero(first > 0)
    if cand.size == 0:
        return x
    heap = [(-first[i], int(i)) for i in cand]
    heapq.heapify(heap)
    for _ in range(sc.crews):
        if not heap:
            break
        g, i = heapq.heappop(heap)
        if -g <= 0:
            break
        x[i] += 1
        nxt = gain(i, int(x[i]))
        if nxt > 0:
            heapq.heappush(heap, (-nxt, i))
    return x


def wind_rule(gust: np.ndarray, customers: np.ndarray, threshold: float, crews: int) -> np.ndarray:
    """Counties at/above the gust threshold share the crews by customers."""
    gust = np.nan_to_num(np.asarray(gust, dtype="float64"), nan=-1.0)
    x = np.zeros(gust.size, dtype="int64")
    hit = np.flatnonzero(gust >= threshold)
    if hit.size == 0 or crews <= 0:
        return x
    if hit.size >= crews:  # more counties than crews: one each, strongest gusts first
        x[hit[np.argsort(-gust[hit])[:crews]]] = 1
        return x
    w = customers[hit] / customers[hit].sum()
    raw = w * crews
    base = np.floor(raw).astype("int64")
    rest = crews - base.sum()
    base[np.argsort(-(raw - base))[:rest]] += 1   # largest remainder
    x[hit] = base
    return x


def realized(actual_ch: np.ndarray, x: np.ndarray, sc: Scenario) -> dict:
    a = float(avoided(np.nan_to_num(actual_ch), x, sc).sum())
    crews = int(x.sum())
    return {"crews_used": crews, "avoided_ch": a, "benefit_usd": a * sc.value_per_ch,
            "cost_usd": crews * sc.crew_cost, "net_usd": a * sc.value_per_ch - crews * sc.crew_cost}


def policies(pdf, sc: Scenario, wind_thresholds=WIND_GRID) -> list[dict]:
    """Every policy's realized result for one region-day (pandas frame)."""
    ch = pdf["customer_hours"].to_numpy(dtype="float64")
    out = []
    x_model = greedy(pdf["expected_ch"].to_numpy(), sc, pdf["p_ge1"].to_numpy(), pdf["ch_if_event"].to_numpy())
    out.append({"policy": "model", "wind_threshold": None, **realized(ch, x_model, sc)})
    for policy, score in (("climatology", "clim_ch"), ("perfect", "customer_hours")):
        out.append({"policy": policy, "wind_threshold": None, **realized(ch, greedy(pdf[score].to_numpy(), sc), sc)})
    gust, cust = pdf["fc_gust_max"].to_numpy(dtype="float64"), pdf["customers"].to_numpy(dtype="float64")
    for t in wind_thresholds:
        out.append({"policy": "wind_rule", "wind_threshold": float(t),
                    **realized(ch, wind_rule(gust, cust, t, sc.crews), sc)})
    return out


def allocations(pdf, sc: Scenario, wind_threshold: float):
    """Per-county crews under the default scenario (for maps and case studies)."""
    res = pdf[["fips", "local_date", "customers", "customer_hours", "expected_ch", "fc_gust_max"]].copy()
    res["crews_model"] = greedy(pdf["expected_ch"].to_numpy(), sc, pdf["p_ge1"].to_numpy(),
                                pdf["ch_if_event"].to_numpy())
    res["crews_wind_rule"] = wind_rule(pdf["fc_gust_max"].to_numpy(dtype="float64"),
                                       pdf["customers"].to_numpy(dtype="float64"), wind_threshold, sc.crews)
    res["crews_perfect"] = greedy(pdf["customer_hours"].to_numpy(), sc)
    return res


def plain_strings(df):
    """pandas 3 stores text as Arrow-backed strings, which Spark's Arrow
    exchange for pandas UDFs does not accept; hand back plain objects."""
    for c in df.columns:
        if str(df[c].dtype) in ("string", "str") or "string" in str(df[c].dtype):
            df[c] = df[c].astype(object)
    return df


def scenario_dict(sc: Scenario) -> dict:
    return asdict(sc)
