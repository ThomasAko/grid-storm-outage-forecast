"""Turn reports/summary.json (written by the `publish` step) into the README's
results section. Every number comes from the run; nothing is typed by hand.

Usage: python scripts/make_results_md.py reports/summary_v2.json > reports/RESULTS_v2.md
"""
import json
import sys

LEVELS = {1: "Minor+", 2: "Moderate+", 3: "Major+", 4: "Severe"}


def main(path):
    r = json.load(open(path))
    m = {(x["split"], x["model"], x["metric"]): x["value"] for x in r["model_metrics"]}
    a, sp = r["assumptions"], r["splits"]
    t = "test"
    if sp.get("test_start"):
        period = f"{sp['test_start']} to {sp.get('end_year', '')}-12-31"
    else:
        period = "years " + ", ".join(map(str, sp["test_years"]))
    out = [f"## Results (held-out test period: {period})", ""]

    out += ["### 1. Severity forecast quality (PR-AUC; higher is better)", "",
            "| Method | " + " | ".join(LEVELS.values()) + " |", "|---|" + "---|" * len(LEVELS)]
    for model, label in (("gbt", "Model (HRRR forecast + history)"), ("wind_rule", "Forecast peak gust"),
                         ("climatology", "County history")):
        vals = [m.get((t, model, f"ge{k}_areaUnderPR")) for k in LEVELS]
        out.append(f"| {label} | " + " | ".join("-" if v is None else f"{v:.3f}" for v in vals) + " |")
    rates = [m.get((t, "data", f"rate_ge{k}")) for k in LEVELS]
    out += ["", "Base rates (PR-AUC of a random ranking): " +
            ", ".join(f"{LEVELS[k]} {100 * v:.2f}%" for k, v in zip(LEVELS, rates) if v is not None) + "."]

    out += ["", "### 2. Expected customer-hours", "",
            "| Method | Share of all customer-hours in its top 1% of county-days | Predicted / actual total |",
            "|---|---|---|"]
    for model, label in (("gbt", "Model"), ("wind_rule", "Forecast peak gust"), ("climatology", "County history")):
        share = m.get((t, model, "ch_share_top1pct"))
        ratio = m.get((t, model, "ch_total_ratio"))
        out.append(f"| {label} | {'-' if share is None else f'{100 * share:.0f}%'} | "
                   f"{'-' if ratio is None else f'{ratio:.2f}'} |")

    out += ["", "### 3. Crew allocation under a fixed budget (default assumptions)", "",
            "| Policy | Crew-days used | Customer-hours avoided | Net value | Share of perfect foresight |",
            "|---|---|---|---|---|"]
    rows = [x for x in r["allocation_summary"] if x["scenario_id"] == 0 and x["split"] == t]
    for x in sorted(rows, key=lambda x: -x["net_usd"]):
        name = x["policy"] + (f" (gust >= {x['wind_threshold']:.0f} m/s)" if x["policy"] == "wind_rule" else "")
        pct = "-" if x["pct_of_perfect"] is None else f"{x['pct_of_perfect']:.0f}%"
        out.append(f"| {name} | {x['crews_used']:,} | {x['avoided_ch']:,.0f} | ${x['net_usd'] / 1e6:,.1f}M | {pct} |")
    out += ["", f"Assumptions (ILLUSTRATIVE, not utility data): {a['crews']} crews per Census division per day, "
                f"${a['crew_cost']:,.0f} per crew-day, ${a['value_per_ch']:.0f} per customer-hour avoided, "
                f"a pre-staged crew avoids up to {a['ch_avoided_per_crew']:,.0f} customer-hours, at most "
                f"{100 * a['max_speedup']:.0f}% of a county's customer-hours avoidable."]
    sens = {}
    for x in r["allocation_summary"]:
        if x["split"] == t and x["policy"] in ("model", "wind_rule"):
            sens.setdefault(x["scenario_id"], {})[x["policy"]] = x["net_usd"]
    wins = sum(1 for v in sens.values() if v.get("model", 0) > v.get("wind_rule", 0))
    out += ["", f"Across {len(sens)} assumption scenarios the model's allocation beats the wind rule in {wins}."]

    out += ["", "### 4. Named storms (out of sample)", "",
            "| Storm | Model used | Actual customer-hours | Top-20 counties found (model / wind rule) | Net value model / wind rule / perfect |",
            "|---|---|---|---|---|"]
    ev = {}
    for x in r["event_summary"]:
        ev.setdefault(x["event"], {"source": x["model_source"]})[(x["grp"], x["metric"])] = x["value"]
    for name, e in ev.items():
        g = lambda k, d=0.0: e.get(k, d)  # noqa: E731
        out.append(f"| {name} | {e['source']} | {g(('actual', 'customer_hours')):,.0f} | "
                   f"{g(('model', 'top20_counties_hit')):.0f} / {g(('wind_rule', 'top20_counties_hit')):.0f} | "
                   f"${g(('model', 'net_usd')) / 1e6:,.1f}M / ${g(('wind_rule', 'net_usd')) / 1e6:,.1f}M / "
                   f"${g(('perfect', 'net_usd')) / 1e6:,.1f}M |")
    print("\n".join(out))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "reports/summary.json")
