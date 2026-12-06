"""Re-run the crew allocation with a client's own assumptions, on a laptop.

Reads the `predictions` table produced by the pipeline (local parquet), so
no retraining is needed; it takes a minute or two.

    python scripts/what_if.py data --crews 80 --crew-cost 12000 \\
        --value-per-ch 18 --max-speedup 0.25 --ch-avoided-per-crew 4000

Prints net value on the test years for the model, the wind rule (threshold
re-tuned on the validation year under these assumptions), county history,
and perfect foresight.
"""
import argparse
import glob
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from outage_forecast import allocate  # noqa: E402
from outage_forecast.divisions import STATE_TO_DIVISION  # noqa: E402
from outage_forecast.pipeline import summarize_policies  # noqa: E402


def main():
    p = argparse.ArgumentParser()
    p.add_argument("data_root")
    p.add_argument("--crews", type=int, default=100, help="crews per Census division per day")
    p.add_argument("--crew-cost", type=float, default=15_000, help="USD per crew-day")
    p.add_argument("--value-per-ch", type=float, default=10, help="USD per customer-hour avoided")
    p.add_argument("--max-speedup", type=float, default=0.30)
    p.add_argument("--ch-avoided-per-crew", type=float, default=5_000,
                   help="customer-hours one pre-staged crew avoids when damage is plentiful")
    a = p.parse_args()
    sc = allocate.Scenario(0, a.crews, a.crew_cost, a.value_per_ch, a.max_speedup, a.ch_avoided_per_crew)

    files = glob.glob(os.path.join(a.data_root, "curated", "predictions", "*", "*.parquet"))
    cols = ["fips", "local_date", "split", "has_forecast", "customers", "customer_hours", "expected_ch",
            "p_ge1", "ch_if_event", "clim_ch", "fc_gust_max"]
    df = pd.concat(pd.read_parquet(f, columns=cols) for f in files)
    df = df[df.split.isin(["valid", "test"]) & df.has_forecast]
    df["division"] = df.fips.str[:2].map(STATE_TO_DIVISION)
    cal = glob.glob(os.path.join(a.data_root, "curated", "allocation_calibration", "*.parquet"))
    if cal:  # same validation-year level calibration as the pipeline
        f = pd.concat(pd.read_parquet(x) for x in cal).set_index("score")["factor"]
        df["expected_ch"] *= f.get("expected_ch", 1.0)
        df["ch_if_event"] *= f.get("expected_ch", 1.0)
        df["clim_ch"] *= f.get("clim_ch", 1.0)
    rows = []
    for (div, day, split), g in df.groupby(["division", "local_date", "split"]):
        for r in allocate.policies(g, sc):
            rows.append({"scenario_id": 0, "split": split, **r})
    totals = (pd.DataFrame(rows).groupby(["scenario_id", "split", "policy", "wind_threshold"], dropna=False)
              .sum(numeric_only=True).reset_index())
    out = summarize_policies(totals)
    out = out[out.split == "test"].sort_values("net_usd", ascending=False)
    pd.set_option("display.width", 160)
    print(out[["policy", "wind_threshold", "crews_used", "avoided_ch", "cost_usd", "net_usd", "pct_of_perfect"]]
          .to_string(index=False))


if __name__ == "__main__":
    main()
