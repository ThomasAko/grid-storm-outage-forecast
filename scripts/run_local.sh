#!/usr/bin/env bash
# Run the whole pipeline locally with PySpark.
#   scripts/run_local.sh data              # real data downloaded by jobs/ingest_raw.py
#   scripts/run_local.sh data_synthetic    # synthetic test fixtures (tests/make_fixtures.py)
# Extra arguments go to every step, e.g. --years 2021-2023 --train_end_year 2021
# Set OF_SPARK_REMOTE=local[*] to run over Spark Connect, as Databricks serverless does.
set -euo pipefail
ROOT="${1:-data}"; shift || true
HERE="$(cd "$(dirname "$0")/.." && pwd)"
for step in clean_outages build_weather build_forecasts build_features train_model allocate_crews case_studies publish; do
  echo "=== $step ==="
  python "$HERE/jobs/run_step.py" --step "$step" --data_root "$ROOT" "$@"
done
echo "Done. Query results with: python scripts/query_local.py $ROOT all"
