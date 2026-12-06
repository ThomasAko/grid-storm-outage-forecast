"""End-to-end: synthetic fixtures -> every step -> expected tables and report.

Slow (a few minutes). Run with: pytest -m e2e
"""
import json
import os
import subprocess
import sys

import pytest

HERE = os.path.dirname(__file__)
ROOT = os.path.join(HERE, "..")
STEPS = ("clean_outages", "build_weather", "build_forecasts", "build_features", "train_model",
         "allocate_crews", "case_studies", "publish")


def synthetic_args(data: str) -> list[str]:
    events = open(os.path.join(data, "events.txt")).read().strip()
    return ["--data_root", data, "--years", "2017-2019", "--start_date", "2017-01-01",
            "--train_end_year", "2017", "--valid_years", "2018", "--test_years", "2019",
            "--hrrr_base", os.path.join(data, "hrrr"), "--hrrr_last_fh", "14", "--hrrr_partitions", "8",
            "--gbt_max_iter", "15", "--events", events]


@pytest.mark.e2e
def test_pipeline_runs_end_to_end(tmp_path):
    data = str(tmp_path / "syn")
    subprocess.run([sys.executable, os.path.join(HERE, "make_fixtures.py"), data, "2017", "2019", "12", "14"],
                   check=True)
    args = synthetic_args(data)
    for step in STEPS:
        subprocess.run([sys.executable, os.path.join(ROOT, "jobs", "run_step.py"), "--step", step,
                        "--mlflow", "off", *args], check=True)
    # Forecast step is incremental: a second run finds nothing to do.
    subprocess.run([sys.executable, os.path.join(ROOT, "jobs", "run_step.py"), "--step", "build_forecasts",
                    "--mlflow", "off", *args], check=True)
    for table in ("counties", "outages_15min", "hrrr_daily", "features", "predictions", "model_metrics",
                  "severity_confusion", "allocation_summary", "allocation_county", "event_summary",
                  "event_county"):
        assert os.path.isdir(os.path.join(data, "curated", table)), table
    report = json.load(open(os.path.join(data, "reports", "summary.json")))
    policies = {r["policy"] for r in report["allocation_summary"]}
    assert policies == {"model", "climatology", "wind_rule", "perfect", "none"}
    assert {r["event"] for r in report["event_summary"]} == {"Synthia", "Testa"}
    sources = {r["event"]: r["model_source"] for r in report["event_summary"]}
    assert sources["Synthia"].startswith("retrained") and sources["Testa"].startswith("main")
    subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "query_local.py"), data, "all"], check=True)
