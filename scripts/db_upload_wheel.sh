#!/usr/bin/env bash
# Build the wheel and copy it into the bundle's landing volume, where the
# Databricks job installs it from. Run after `databricks bundle deploy`
# (which creates the volume) and again after every code change.
#
#   scripts/db_upload_wheel.sh /Volumes/workspace/dev_<you>_storm_outage_bronze/landing
#
# Find the exact volume path with: databricks volumes list workspace <bronze schema>
set -euo pipefail
VOLUME="${1:?usage: $0 /Volumes/<catalog>/<bronze schema>/landing}"
HERE="$(cd "$(dirname "$0")/.." && pwd)"
rm -rf "$HERE/dist"
python "$HERE/scripts/build_wheel.py"
WHEEL=$(ls "$HERE"/dist/outage_forecast-*.whl)
databricks fs mkdir "dbfs:$VOLUME/artifacts"
databricks fs cp --overwrite "$WHEEL" "dbfs:$VOLUME/artifacts/$(basename "$WHEEL")"
echo "uploaded $(basename "$WHEEL") to $VOLUME/artifacts"
