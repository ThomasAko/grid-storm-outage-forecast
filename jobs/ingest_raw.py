"""Job 1 - land the raw source files.

On AWS this runs as a Glue *Python shell* job (no Spark needed): it streams
the EAGLE-I CSVs (~13 GB for 2014-2025) from Figshare, the Census county
gazetteer and county boundaries straight into the raw zone of the data lake.
GHCN-Daily is already on S3 (AWS Open Data bucket noaa-ghcn-pds), so on AWS
it is read in place. HRRR forecasts are never copied: the build_forecasts
step reads only the byte ranges it needs from s3://noaa-hrrr-bdp-pds.

Locally (`--data_root data`) it writes to ./data/raw. On Databricks the
data root is a Unity Catalog volume (/Volumes/<catalog>/bronze/landing),
which behaves like a local folder. `--with_ghcn yes` also downloads the GHCN
yearly files over HTTPS (needed off AWS-Glue, where S3 is not read directly).

Usage:
    python jobs/ingest_raw.py --data_root s3://my-bucket --years 2015-2024
"""
from __future__ import annotations

import argparse
import io
import os
import shutil
import sys
import urllib.request
import zipfile

_here = os.path.dirname(os.path.abspath(globals().get("__file__") or sys.argv[0]))
sys.path.insert(0, os.path.join(_here, "..", "src"))
try:
    from outage_forecast.config import COUNTY_SHAPES_URL, EAGLEI_FIGSHARE_FILES, GAZETTEER_URL, _parse_years
except ImportError:  # Glue Python shell: config.py is shipped on its own via --extra-py-files
    from config import COUNTY_SHAPES_URL, EAGLEI_FIGSHARE_FILES, GAZETTEER_URL, _parse_years  # type: ignore

GHCN_HTTP = "https://noaa-ghcn-pds.s3.amazonaws.com"
UA = {"User-Agent": "grid-storm-outage-forecast/1.0 (portfolio project)"}


def _args() -> argparse.Namespace:
    try:  # Glue Python shell
        from awsglue.utils import getResolvedOptions  # type: ignore

        keys = [k for k in ("data_root", "years", "with_ghcn") if f"--{k}" in sys.argv]
        a = getResolvedOptions(sys.argv, keys)
        return argparse.Namespace(data_root=a["data_root"], years=a.get("years", "2018-2024"),
                                  with_ghcn=a.get("with_ghcn", "no"))
    except ImportError:
        p = argparse.ArgumentParser()
        p.add_argument("--data_root", default="data")
        p.add_argument("--years", default="2018-2024")
        p.add_argument("--with_ghcn", default="no")
        return p.parse_args()


class Sink:
    """Write a stream to S3 or to a local path."""

    def __init__(self, root: str):
        self.root = root.rstrip("/")
        self.s3 = None
        if self.root.startswith("s3://"):
            import boto3

            self.s3 = boto3.client("s3")
            self.bucket, _, self.prefix = self.root[5:].partition("/")

    def exists(self, rel: str) -> bool:
        if self.s3:
            try:
                self.s3.head_object(Bucket=self.bucket, Key=self._key(rel))
                return True
            except Exception:
                return False
        return os.path.exists(os.path.join(self.root, rel))

    def _key(self, rel: str) -> str:
        return f"{self.prefix}/{rel}".lstrip("/")

    def put_stream(self, rel: str, stream) -> None:
        if self.s3:
            from boto3.s3.transfer import TransferConfig

            cfg = TransferConfig(multipart_chunksize=64 * 1024 * 1024, max_concurrency=4)
            self.s3.upload_fileobj(stream, self.bucket, self._key(rel), Config=cfg)
        else:
            path = os.path.join(self.root, rel)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as fh:
                shutil.copyfileobj(stream, fh, length=16 * 1024 * 1024)

    def put_bytes(self, rel: str, data: bytes) -> None:
        self.put_stream(rel, io.BytesIO(data))


def fetch(url: str):
    return urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120)


def main() -> None:
    a = _args()
    years = _parse_years(a.years)
    sink = Sink(a.data_root)

    wanted = [f"eaglei_outages_{y}.csv" for y in years] + ["MCC.csv", "coverage_history.csv", "DQI.csv"]
    for name in wanted:
        rel = f"raw/eaglei/{name}"
        if sink.exists(rel):
            print(f"skip {rel} (already there)")
            continue
        file_id = EAGLEI_FIGSHARE_FILES[name]
        print(f"downloading {name} (figshare file {file_id})")
        with fetch(f"https://ndownloader.figshare.com/files/{file_id}") as resp:
            sink.put_stream(rel, resp)

    rel = "raw/gazetteer/counties.txt"
    if not sink.exists(rel):
        print("downloading county gazetteer")
        with fetch(GAZETTEER_URL) as resp:
            z = zipfile.ZipFile(io.BytesIO(resp.read()))
        txt = next(n for n in z.namelist() if n.endswith(".txt"))
        sink.put_bytes(rel, z.read(txt))

    rel = "raw/shapes/cb_2020_us_county_500k.zip"
    if not sink.exists(rel):
        print("downloading county boundaries")
        with fetch(COUNTY_SHAPES_URL) as resp:
            sink.put_stream(rel, resp)

    if a.with_ghcn.lower() in ("yes", "true", "1"):
        for y in [min(years) - 1, *years]:
            rel = f"raw/ghcn/by_year/{y}.csv"
            if not sink.exists(rel):
                print(f"downloading GHCN {y}")
                with fetch(f"{GHCN_HTTP}/csv/by_year/{y}.csv") as resp:
                    sink.put_stream(rel, resp)
        if not sink.exists("raw/ghcn/ghcnd-stations.txt"):
            with fetch(f"{GHCN_HTTP}/ghcnd-stations.txt") as resp:
                sink.put_stream("raw/ghcn/ghcnd-stations.txt", resp)
    print("ingest complete")


if __name__ == "__main__":
    main()
