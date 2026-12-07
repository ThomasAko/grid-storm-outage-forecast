"""Run one pipeline step:  python jobs/run_step.py --step clean_outages --data_root data

Used by local runs and AWS Glue. On Databricks the same function runs as the
`run_step` entry point of the installed wheel.
"""
import os
import sys

# Make src/ importable when running from a checkout
# (on Glue the package arrives through --extra-py-files instead).
_here = os.path.dirname(os.path.abspath(globals().get("__file__") or sys.argv[0]))
_src = os.path.join(_here, "..", "src")
if os.path.isdir(_src):
    sys.path.insert(0, os.path.abspath(_src))

from outage_forecast.cli import run_step  # noqa: E402

if __name__ == "__main__":
    run_step()
