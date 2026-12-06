"""Run one pipeline step:  python jobs/run_step.py --step clean_outages --data_root data

Used unchanged by local runs, AWS Glue and Databricks jobs.
"""
import os
import sys

# Make src/ importable when running from a checkout or a Databricks bundle
# (on Glue the package arrives through --extra-py-files instead).
_here = os.path.dirname(os.path.abspath(globals().get("__file__") or sys.argv[0]))
_src = os.path.join(_here, "..", "src")
if os.path.isdir(_src):
    sys.path.insert(0, os.path.abspath(_src))

from outage_forecast.pipeline import STEPS  # noqa: E402
from outage_forecast.spark_utils import get_config, get_spark, parse_job_args  # noqa: E402


def main() -> None:
    step = parse_job_args().get("step")
    if step not in STEPS:
        raise SystemExit(f"--step must be one of {sorted(STEPS)}, got {step!r}")
    cfg = get_config()
    spark = get_spark(step)
    STEPS[step](cfg, spark)


if __name__ == "__main__":
    main()
