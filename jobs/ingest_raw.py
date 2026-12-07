"""Job 1 - land the raw source files. The logic lives in outage_forecast/ingest.py.

    python jobs/ingest_raw.py --data_root data --years 2018-2024 --with_ghcn yes
"""
import os
import sys

_here = os.path.dirname(os.path.abspath(globals().get("__file__") or sys.argv[0]))
_src = os.path.join(_here, "..", "src")
if os.path.isdir(_src):
    sys.path.insert(0, os.path.abspath(_src))

try:
    from outage_forecast.ingest import main
except ImportError:  # Glue Python shell: ingest.py and config.py arrive as plain modules
    from ingest import main  # type: ignore

if __name__ == "__main__":
    main()
