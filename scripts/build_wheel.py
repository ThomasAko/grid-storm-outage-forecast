"""Build dist/outage_forecast-<version>-py3-none-any.whl.

The analysis SQL (sql/analysis/*.sql) is copied into the package for the
build, so the `publish` step can create its views from an installed wheel.

    python scripts/build_wheel.py
"""
import glob
import os
import shutil
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SQL_DST = os.path.join(ROOT, "src", "outage_forecast", "_sql")


def main() -> None:
    shutil.rmtree(SQL_DST, ignore_errors=True)
    os.makedirs(SQL_DST)
    for f in glob.glob(os.path.join(ROOT, "sql", "analysis", "*.sql")):
        shutil.copy(f, SQL_DST)
    try:
        for d in ("build", os.path.join("src", "outage_forecast.egg-info")):
            shutil.rmtree(os.path.join(ROOT, d), ignore_errors=True)
        subprocess.run([sys.executable, "-m", "pip", "wheel", "--no-deps",
                        "-w", os.path.join(ROOT, "dist"), ROOT], check=True)
    finally:
        shutil.rmtree(SQL_DST, ignore_errors=True)
        for d in ("build", os.path.join("src", "outage_forecast.egg-info")):
            shutil.rmtree(os.path.join(ROOT, d), ignore_errors=True)
    print("built:", *glob.glob(os.path.join(ROOT, "dist", "*.whl")))


if __name__ == "__main__":
    main()
