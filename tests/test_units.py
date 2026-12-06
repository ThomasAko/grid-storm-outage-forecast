"""Fast unit tests for the cleaning, feature and value logic."""
import datetime as dt

from pyspark.sql import functions as F

from outage_forecast import allocate, clean, features, hrrr
from outage_forecast.config import PipelineConfig, _parse_years


def test_parse_years():
    assert _parse_years("2015-2017") == (2015, 2016, 2017)
    assert _parse_years("2023,2024") == (2023, 2024)


def test_fips_padding_and_column_normalization(spark):
    df = spark.createDataFrame([("1001", 5), ("17031", 7), ("6037.0", 1)], ["FIPS Code", "Sum"])
    df = clean.normalize_columns(df)
    assert df.columns == ["fips_code", "sum"]
    got = [r[0] for r in df.select(clean.fips5(F.col("fips_code"))).collect()]
    assert got == ["01001", "17031", "06037"]


def _counties(spark):
    return spark.createDataFrame(
        [("01001", 1000.0, -6)], "fips string, customers double, utc_offset_h int")


def test_clean_drops_bad_rows(spark):
    cfg = PipelineConfig()
    ts = dt.datetime(2020, 1, 1, 12, 0)
    raw = spark.createDataFrame([
        ("01001", 10.0, ts, 2020),
        ("01001", 12.0, ts, 2020),     # duplicate run -> keep max (12)
        ("01001", -3.0, ts, 2020),     # negative -> drop
        ("01001", 5000.0, ts + dt.timedelta(minutes=15), 2020),  # > customers -> drop
        ("99999", 4.0, ts, 2020),      # unknown county -> drop
        ("abc", 4.0, ts, 2020),        # bad FIPS -> drop
    ], "fips string, customers_out double, run_ts_utc timestamp, source_year int")
    out, dq = clean.clean_outages(raw, _counties(spark), cfg)
    rows = out.collect()
    assert len(rows) == 1 and rows[0]["customers_out"] == 12.0
    # 12:00 UTC at UTC-6 is still 2020-01-01 local
    assert rows[0]["local_date"] == dt.date(2020, 1, 1)
    d = dq.first().asDict()
    assert d["rows_raw"] == 6 and d["rows_implausible"] == 1 and d["rows_unknown_county"] == 1


def test_local_day_shift(spark):
    cfg = PipelineConfig()
    raw = spark.createDataFrame([("01001", 3.0, dt.datetime(2020, 1, 2, 3, 0), 2020)],
                                "fips string, customers_out double, run_ts_utc timestamp, source_year int")
    out, _ = clean.clean_outages(raw, _counties(spark), cfg)
    # 03:00 UTC on Jan 2 is 21:00 on Jan 1 at UTC-6
    assert out.first()["local_date"] == dt.date(2020, 1, 1)


def test_collection_gap_detection(spark):
    cfg = PipelineConfig()
    base = dt.datetime(2020, 1, 1)
    full = [("01001", 1.0, base + dt.timedelta(minutes=15 * k)) for k in range(96)]
    sparse = [("01001", 1.0, base + dt.timedelta(days=1, minutes=15 * k)) for k in range(10)]
    df = spark.createDataFrame(full + sparse, "fips string, customers_out double, run_ts_utc timestamp")
    gaps = {r["utc_date"]: r["is_gap"] for r in clean.collection_gaps(df, cfg).collect()}
    assert gaps[dt.date(2020, 1, 1)] is False and gaps[dt.date(2020, 1, 2)] is True


def test_outage_history_features_use_only_past(spark):
    """An outage on day d must not leak into day d's own history features."""
    cfg = PipelineConfig(years=(2020,), start_date="2020-01-01", train_end_year=2020)
    days = [dt.date(2020, 1, 1) + dt.timedelta(days=i) for i in range(10)]
    panel = spark.createDataFrame(
        [("01001", "AL", "X", 100000.0, 1.0, 33.0, -86.0, d) for d in days],
        "fips string, state_abbr string, county_name string, customers double, "
        "customer_density double, lat double, lon double, local_date date")
    daily = spark.createDataFrame([("01001", days[5], 30000.0, 90000.0, False)],
                                  "fips string, local_date date, peak_out double, customer_hours double, in_gap boolean")
    obs = spark.createDataFrame([("01001", days[0], 1.0, 0.0)],
                                "fips string, date date, prcp_mean_mm double, snow_depth_max_mm double")
    fc_cols = ", ".join(f"{c} double" for c in hrrr.OUTPUT_COLUMNS)
    fc = spark.createDataFrame([("01001", days[5], *([30.0] * len(hrrr.OUTPUT_COLUMNS)))],
                               f"fips string, date date, {fc_cols}")
    f = {r["local_date"]: r for r in features.build_features(panel, daily, obs, fc, cfg).collect()}
    assert f[days[5]]["severity"] == 3                                # 30,000 out: Major
    assert f[days[5]]["fc_gust_max"] == 30.0 and f[days[5]]["has_forecast"]
    assert not f[days[4]]["has_forecast"] and f[days[4]]["fc_gust_max"] == features.MISSING
    assert f[days[5]]["out_share_lag2"] in (0.0, features.MISSING)   # own outage not visible
    assert f[days[6]]["out_share_lag2"] in (0.0, features.MISSING)   # nor the next day
    assert f[days[7]]["out_share_lag2"] == 0.3                       # two days later it is


def test_idx_parsing_and_field_lookup():
    text = ("1:0:d=2021082818:TMP:2 m above ground:12 hour fcst:\n"
            "2:500:d=2021082818:GUST:surface:12 hour fcst:\n"
            "3:900:d=2021082818:APCP:surface:11-12 hour acc fcst:\n")
    idx = hrrr.parse_idx(text)
    assert idx[0] == (0, 499, "TMP:2 m above ground:12 hour fcst")
    assert hrrr.find(idx, r"GUST:surface:12 hour fcst") == (500, 899)
    assert hrrr.find(idx, r"APCP:surface:11-12 hour acc") == (900, None)
    assert hrrr.find(idx, r"APCP:surface:0-12 hour acc") is None
    assert hrrr.grib_path("s3x", dt.date(2021, 8, 28), 18, 7).endswith(
        "hrrr.20210828/conus/hrrr.t18z.wrfsfcf07.grib2")


def _sc(**kw):
    base = dict(scenario_id=0, crews=5, crew_cost=100.0, value_per_ch=1.0, max_speedup=0.5, ch_avoided_per_crew=200.0)
    base.update(kw)
    return allocate.Scenario(**base)


def test_greedy_allocation_is_optimal_against_brute_force():
    import itertools

    import numpy as np

    sc = _sc()
    ech = np.array([0.0, 150.0, 900.0, 2500.0])
    best, best_x = -1e18, None
    for x in itertools.product(range(6), repeat=4):
        x = np.array(x)
        if x.sum() > sc.crews:
            continue
        v = (allocate.avoided(ech, x, sc) * sc.value_per_ch).sum() - sc.crew_cost * x.sum()
        if v > best + 1e-9:
            best, best_x = v, x
    got = allocate.greedy(ech, sc)
    got_v = (allocate.avoided(ech, got, sc) * sc.value_per_ch).sum() - sc.crew_cost * got.sum()
    assert abs(got_v - best) < 1e-6, (got, best_x)
    assert got[0] == 0                                   # nothing where nothing is expected
    assert allocate.greedy(np.array([10.0, 20.0]), sc).sum() == 0   # not worth a crew anywhere


def test_wind_rule_shares_crews_by_customers():
    import numpy as np

    x = allocate.wind_rule(np.array([10, 25, 30, 26.0]), np.array([1e5, 1e5, 3e5, 1e5]), 25.0, 10)
    assert x[0] == 0 and x.sum() == 10 and x[2] == 6
    x = allocate.wind_rule(np.array([30, 31, 32.0]), np.array([1.0, 1.0, 1.0]), 25.0, 2)
    assert list(x) == [0, 1, 1]                          # fewer crews than counties: strongest gusts


def test_policy_summary_picks_wind_threshold_on_validation():
    import pandas as pd

    from outage_forecast.pipeline import summarize_policies

    rows = []
    for split in ("valid", "test"):
        for t, net in ((20.0, 5.0 if split == "valid" else 1.0), (30.0, 3.0 if split == "valid" else 9.0)):
            rows.append(dict(scenario_id=0, split=split, policy="wind_rule", wind_threshold=t,
                             crews_used=1, avoided_ch=1, benefit_usd=1, cost_usd=1, net_usd=net))
        for p, net in (("model", 7.0), ("perfect", 10.0), ("climatology", 2.0)):
            rows.append(dict(scenario_id=0, split=split, policy=p, wind_threshold=None,
                             crews_used=1, avoided_ch=1, benefit_usd=1, cost_usd=1, net_usd=net))
    s = summarize_policies(pd.DataFrame(rows))
    w = s[(s.policy == "wind_rule") & (s.split == "test")].iloc[0]
    assert w.wind_threshold == 20.0 and w.net_usd == 1.0   # chosen on valid, not on test
    m = s[(s.policy == "model") & (s.split == "test")].iloc[0]
    assert m.pct_of_perfect == 70.0


def test_mixture_greedy_is_optimal_and_differs_from_mean():
    import itertools

    import numpy as np

    sc = _sc(crews=4, crew_cost=30.0, ch_avoided_per_crew=300.0)
    p = np.array([0.3, 1.0, 0.9])
    hi = np.array([1000.0, 300.0, 50.0])
    ech = p * hi + (1 - p) * np.array([10.0, 0.0, 5.0])

    def value(x):
        lo = (ech - p * hi) / np.maximum(1 - p, 1e-9)
        lo = np.where(p < 1, lo, 0.0)
        a = p * allocate.avoided(hi, x, sc) + (1 - p) * allocate.avoided(lo, x, sc)
        return (a * sc.value_per_ch).sum() - sc.crew_cost * x.sum()

    best = max((value(np.array(x)), x) for x in itertools.product(range(5), repeat=3) if sum(x) <= sc.crews)
    got = allocate.greedy(ech, sc, p, hi)
    assert abs(value(got) - best[0]) < 1e-6
