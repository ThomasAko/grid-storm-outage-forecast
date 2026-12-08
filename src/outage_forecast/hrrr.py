"""Day-ahead weather forecasts from NOAA's HRRR model, reduced to county-days.

Source: s3://noaa-hrrr-bdp-pds (AWS Open Data), GRIB2 files laid out as
    hrrr.YYYYMMDD/conus/hrrr.tHHz.wrfsfcfFF.grib2   (+ .idx byte index)

Forecast used for local day d: the 18Z run of day d-1, forecast hours 12-36,
valid 06Z on d to 06Z on d+1 (midnight to midnight Central time). That run is
published around 1:30-2 pm Central on d-1, which is when the staging decision
is made. Full 36-hour runs exist from 12 July 2018 (HRRR v3).

Each GRIB2 file is ~100-150 MB, but only ~8 fields are needed. The .idx file
gives every field's byte offset, so each field is fetched with an HTTP range
request (roughly 1-2 MB) instead of downloading whole files: an estimated
0.3-0.5 TB read for 2018-2024 rather than roughly 7 TB of whole files.

Per run, per grid point (3 km, ~1.9 million points) the job keeps the
day's maximum gust, maximum 10 m wind, total rain, any freezing rain, snow,
maximum updraft helicity (severe-storm signal) and minimum temperature,
then summarizes the points inside each county (Census polygons): maximum,
90th percentile, mean, and the share of the county above damage thresholds.
"""
from __future__ import annotations

import io
import os
import re
import urllib.request
from datetime import date, datetime, timedelta

import numpy as np

# (feature, idx pattern, kind). {h} = forecast hour, {p} = previous hour.
HOURLY_FIELDS = [
    ("gust", r"GUST:surface:{h} hour fcst", "max"),
    ("wind10", r"WIND:10 m above ground:{p}-{h} hour max fcst", "max"),
    ("apcp", r"APCP:surface:{p}-{h} hour acc", "sum"),
    ("cfrzr", r"CFRZR:surface:{h} hour fcst", "any"),
    ("uh", r"MXUPHL:5000-2000 m above ground:{p}-{h} hour max fcst", "max"),
    ("t2m", r"TMP:2 m above ground:{h} hour fcst", "min"),
]
# Run-total accumulations: read at the first and last hour, difference taken.
CUMULATIVE_FIELDS = [
    ("asnow", r"ASNOW:surface:0-{h} hour acc", 1000.0),  # m -> mm
    ("frzr", r"FRZR:surface:0-{h} hour acc", 1.0),       # kg/m2 = mm
]

OUTPUT_COLUMNS = [
    "fc_gust_max", "fc_gust_p90", "fc_gust_mean", "fc_gust_frac20", "fc_gust_frac26",
    "fc_wind10_max", "fc_prcp_mean", "fc_prcp_max", "fc_prcp_frac50", "fc_frzr_frac",
    "fc_frzr_mean", "fc_snow_mean", "fc_snow_max", "fc_uh_max", "fc_t2m_min", "fc_hours",
]

UA = {"User-Agent": "grid-storm-outage-forecast/1.0 (portfolio project)"}


# --------------------------------------------------------------------------
# Locations and byte ranges
# --------------------------------------------------------------------------
def grib_path(base: str, run_date: date, cycle: int, fh: int) -> str:
    return (f"{base.rstrip('/')}/hrrr.{run_date:%Y%m%d}/conus/"
            f"hrrr.t{cycle:02d}z.wrfsfcf{fh:02d}.grib2")


def parse_idx(text: str) -> list[tuple[int, int | None, str]]:
    """[(start, end_inclusive_or_None, description)], description = 'VAR:LEVEL:FCST'."""
    rows = []
    for line in text.strip().splitlines():
        parts = line.split(":")
        if len(parts) < 6:
            continue
        rows.append((int(parts[1]), ":".join(parts[3:6])))
    out = []
    for i, (start, desc) in enumerate(rows):
        end = rows[i + 1][0] - 1 if i + 1 < len(rows) else None
        out.append((start, end, desc))
    return out


def find(index, pattern: str):
    rx = re.compile("^" + pattern)
    for start, end, desc in index:
        if rx.match(desc):
            return start, end
    return None


def read_bytes(path: str, start: int = 0, end: int | None = None) -> bytes:
    """Whole file or a byte range, from HTTP(S), S3 or the local filesystem."""
    if path.startswith("http"):
        headers = dict(UA)
        if start or end is not None:
            headers["Range"] = f"bytes={start}-{'' if end is None else end}"
        for attempt in range(4):
            try:
                with urllib.request.urlopen(urllib.request.Request(path, headers=headers), timeout=60) as r:
                    return r.read()
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    raise FileNotFoundError(path) from e
                if attempt == 3:
                    raise
            except OSError:
                if attempt == 3:
                    raise
        raise RuntimeError("unreachable")
    if path.startswith("s3://"):
        import boto3

        bucket, _, key = path[5:].partition("/")
        kw = {}
        if start or end is not None:
            kw["Range"] = f"bytes={start}-{'' if end is None else end}"
        return boto3.client("s3").get_object(Bucket=bucket, Key=key, **kw)["Body"].read()
    with open(path, "rb") as fh:
        fh.seek(start)
        return fh.read() if end is None else fh.read(end - start + 1)


def write_bytes(path: str, data: bytes) -> None:
    if path.startswith("s3://"):
        import boto3

        bucket, _, key = path[5:].partition("/")
        boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=data)
    else:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(data)


def decode(grib: bytes, with_latlon: bool = False):
    """One GRIB2 message -> flat float32 array (NaN where masked)."""
    import pygrib

    msg = pygrib.fromstring(grib)
    vals = np.ma.filled(np.ma.asarray(msg.values, dtype="float64"), np.nan).astype("float32").ravel()
    if with_latlon:
        lat, lon = msg.latlons()
        lon = np.where(lon > 180, lon - 360, lon)
        return vals, lat.ravel(), lon.ravel()
    return vals


# --------------------------------------------------------------------------
# County <-> grid mapping (built once, on the driver)
# --------------------------------------------------------------------------
def build_county_grid(cfg, sample_run: date) -> dict:
    """Assign every HRRR grid point to the county polygon that contains it.

    Small counties (some Virginia independent cities) contain no 3 km grid
    point; they get the grid point nearest their centroid.
    """
    import shapefile  # pyshp
    from shapely import STRtree, points
    from shapely.geometry import shape

    path = grib_path(cfg.hrrr_base, sample_run, cfg.hrrr_cycle, cfg.hrrr_first_fh)
    index = parse_idx(read_bytes(path + ".idx").decode())
    rng = find(index, HOURLY_FIELDS[-1][1].format(h=cfg.hrrr_first_fh, p=cfg.hrrr_first_fh - 1))
    if rng is None:
        raise ValueError(f"no 2 m temperature field in {path}")
    _, lat, lon = decode(read_bytes(path, *rng), with_latlon=True)

    zip_path = f"{cfg.raw_shapes}/cb_2020_us_county_500k.zip"
    reader = shapefile.Reader(shp=io.BytesIO(_zip_member(zip_path, ".shp")),
                              dbf=io.BytesIO(_zip_member(zip_path, ".dbf")))
    names = [f[0].lower() for f in reader.fields[1:]]
    geoid_i = names.index("geoid")
    fips, polys = [], []
    for rec, shp in zip(reader.iterRecords(), reader.iterShapes()):
        fips.append(str(rec[geoid_i]).zfill(5))
        polys.append(shape(shp.__geo_interface__))

    tree = STRtree(polys)
    pts = points(lon, lat)
    pt_idx, poly_idx = tree.query(pts, predicate="within")
    assign = np.full(lat.size, -1, dtype="int32")
    assign[pt_idx] = poly_idx

    missing = np.setdiff1d(np.arange(len(polys)), np.unique(poly_idx))
    extra_pt, extra_poly = [], []
    for k in missing:  # nearest grid point to the centroid
        c = polys[k].representative_point()
        d2 = (lat - c.y) ** 2 + ((lon - c.x) * np.cos(np.radians(c.y))) ** 2
        extra_pt.append(int(np.argmin(d2)))
        extra_poly.append(int(k))
    return {"fips": np.array(fips), "assign": assign,
            "extra_pt": np.array(extra_pt, dtype="int64"), "extra_poly": np.array(extra_poly, dtype="int64")}


def _zip_member(zip_path: str, suffix: str) -> bytes:
    import zipfile

    z = zipfile.ZipFile(io.BytesIO(read_bytes(zip_path)))
    name = next(n for n in z.namelist() if n.lower().endswith(suffix))
    return z.read(name)


def save_grid(grid: dict, path: str) -> None:
    buf = io.BytesIO()
    np.savez_compressed(buf, **grid)
    write_bytes(path, buf.getvalue())


_GRID_CACHE: dict = {}


def load_grid(path: str) -> dict:
    if path not in _GRID_CACHE:
        z = np.load(io.BytesIO(read_bytes(path)), allow_pickle=False)
        _GRID_CACHE[path] = {k: z[k] for k in z.files}
    return _GRID_CACHE[path]


# --------------------------------------------------------------------------
# One forecast run -> county features for the next local day
# --------------------------------------------------------------------------
def _read_field(path: str, rng, size: int | None):
    """Decode one field; None if the archive is missing it or it is unreadable.

    NOAA's archive has holes: sometimes an .idx exists but the GRIB2 file
    does not (404), or a message is truncated. One bad hour should cost that
    hour, not the whole job. Raises FileNotFoundError so the caller can skip
    the rest of a missing file without more requests.
    """
    try:
        data = read_bytes(path, *rng)
    except FileNotFoundError:
        raise
    except Exception:  # noqa: BLE001  (network error after retries)
        return None
    # A complete GRIB2 message starts with "GRIB" and ends with "7777"; a
    # truncated one can crash the C decoder outright, so check before decoding.
    if not (data.startswith(b"GRIB") and data.endswith(b"7777")):
        return None
    try:
        v = decode(data)
    except Exception:  # noqa: BLE001
        return None
    if size is not None and v.size != size:
        return None
    return v


def process_run(base: str, run_date: date, cycle: int, fh0: int, fh1: int, grid: dict, step: int = 1):
    """Return a pandas DataFrame (one row per county) or None if the run is missing.

    step > 1 reads every step-th forecast hour only (faster). Hourly maxima
    are then taken over the sampled hours, and hourly rain is scaled by step
    as an approximation of the day's total.
    """
    import pandas as pd

    acc: dict[str, np.ndarray] = {}
    cum_first: dict[str, np.ndarray] = {}
    cum_last: dict[str, np.ndarray] = {}
    hours = 0
    hours_to_read = list(range(fh0, fh1 + 1, step))
    if hours_to_read[-1] != fh1:
        hours_to_read.append(fh1)
    for h in hours_to_read:
        path = grib_path(base, run_date, cycle, h)
        try:
            index = parse_idx(read_bytes(path + ".idx").decode())
        except FileNotFoundError:
            continue
        got = False
        try:
            for name, pattern, kind in HOURLY_FIELDS:
                rng = find(index, pattern.format(h=h, p=h - 1))
                if rng is None:
                    continue
                size = next(iter(acc.values())).size if acc else None
                v = _read_field(path, rng, size)
                if v is None:
                    continue
                got = True
                if name not in acc:
                    acc[name] = ((v > 0.5).astype("float32") if kind == "any"
                                 else np.nan_to_num(v) * step if kind == "sum" else v.copy())
                    continue
                if kind == "max":
                    np.fmax(acc[name], v, out=acc[name])
                elif kind == "min":
                    np.fmin(acc[name], v, out=acc[name])
                elif kind == "sum":
                    acc[name] += np.nan_to_num(v) * step
                elif kind == "any":
                    np.fmax(acc[name], (v > 0.5).astype("float32"), out=acc[name])
            for name, pattern, scale in CUMULATIVE_FIELDS:
                if h in (fh0, fh1):
                    rng = find(index, pattern.format(h=h))
                    if rng:
                        v = _read_field(path, rng, None)
                        if v is None:
                            continue
                        v = v * scale
                        (cum_first if h == fh0 else cum_last)[name] = v
        except FileNotFoundError:  # .idx present but the GRIB2 file is missing
            pass
        hours += int(got)
    if hours == 0:
        return None

    n = grid["assign"].size
    nan = np.full(n, np.nan, dtype="float32")
    pts = {k: acc.get(k, nan) for k in ("gust", "wind10", "apcp", "cfrzr", "uh", "t2m")}
    for name, _, _ in CUMULATIVE_FIELDS:
        if name in cum_first and name in cum_last:
            pts[name] = np.clip(cum_last[name] - cum_first[name], 0, None)
        else:
            pts[name] = nan

    # Points inside counties, plus nearest points for counties without any.
    sel = np.concatenate([np.flatnonzero(grid["assign"] >= 0), grid["extra_pt"]])
    county = np.concatenate([grid["assign"][grid["assign"] >= 0], grid["extra_poly"]])
    df = pd.DataFrame({k: v[sel] for k, v in pts.items()})
    df["county"] = county
    df["gust20"] = (df["gust"] >= 20).astype("float32")   # ~45 mph: tree limbs, scattered outages
    df["gust26"] = (df["gust"] >= 26).astype("float32")   # ~58 mph: NWS severe-wind threshold
    df["rain50"] = (df["apcp"] >= 50).astype("float32")
    g = df.groupby("county")
    out = pd.DataFrame({
        "fc_gust_max": g["gust"].max(), "fc_gust_p90": g["gust"].quantile(0.9),
        "fc_gust_mean": g["gust"].mean(), "fc_gust_frac20": g["gust20"].mean(),
        "fc_gust_frac26": g["gust26"].mean(), "fc_wind10_max": g["wind10"].max(),
        "fc_prcp_mean": g["apcp"].mean(), "fc_prcp_max": g["apcp"].max(),
        "fc_prcp_frac50": g["rain50"].mean(), "fc_frzr_frac": g["cfrzr"].mean(),
        "fc_frzr_mean": g["frzr"].mean(), "fc_snow_mean": g["asnow"].mean(),
        "fc_snow_max": g["asnow"].max(), "fc_uh_max": g["uh"].max(),
        "fc_t2m_min": g["t2m"].min() - 273.15,
    })
    out["fc_hours"] = hours
    out = out.reset_index()
    out["fips"] = grid["fips"][out["county"].to_numpy()]
    out["date"] = run_date + timedelta(days=1)
    return out.drop(columns="county")[["fips", "date", *OUTPUT_COLUMNS]]


def run_partition(batches, base: str, cycle: int, fh0: int, fh1: int, grid_path: str, step: int = 1):
    """mapInPandas body: each input row is one run date."""
    import pandas as pd

    grid = load_grid(grid_path)
    for pdf in batches:
        frames = []
        for rd in pdf["run_date"]:
            rd = rd if isinstance(rd, date) else pd.Timestamp(rd).date()
            out = process_run(base, rd, cycle, fh0, fh1, grid, step)
            if out is not None:
                frames.append(out)
        if frames:
            res = pd.concat(frames, ignore_index=True)
            for c in OUTPUT_COLUMNS:
                res[c] = res[c].astype("float64")
            res["fips"] = res["fips"].astype(object)
            yield res


def run_dates(start: str, end: str) -> list[date]:
    """Run dates (d-1) for local days d from start to end inclusive."""
    d0 = datetime.strptime(start, "%Y-%m-%d").date()
    d1 = datetime.strptime(end, "%Y-%m-%d").date()
    return [d0 - timedelta(days=1) + timedelta(days=i) for i in range((d1 - d0).days + 1)]
