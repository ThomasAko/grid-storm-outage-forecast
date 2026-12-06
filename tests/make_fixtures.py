"""Generate SYNTHETIC raw files with the same layout and quirks as the real
sources, so the whole pipeline can be tested without downloading anything.

Nothing produced here is real data and no result computed from it should be
reported anywhere. It exists only to exercise the code paths:
  * EAGLE-I: FIPS without the leading zero (Alabama = 01xxx), duplicates,
    negative and impossible counts, the `sum` -> `customers_out` rename, a
    national collection gap;
  * GHCN-Daily: long format with a header row, QC-flagged values, rain-only
    gauges and full airport stations;
  * HRRR: real GRIB2 messages (written with ecCodes) on a small regular grid,
    with .idx byte indexes in the same text format as NOAA's, laid out as
    hrrr.YYYYMMDD/conus/hrrr.t18z.wrfsfcfFF.grib2;
  * Census county boundaries: a zipped shapefile with GEOID polygons.

Storms drive outages; the HRRR "forecast" is the storm's gust plus forecast
error, so forecasts are informative but imperfect. Two named storms are
planted: "Synthia" (valid year) and "Testa" (test year).

Usage: python tests/make_fixtures.py <out_root> [first_year last_year [first_fh last_fh]]
"""
from __future__ import annotations

import csv
import io
import math
import os
import random
import sys
import zipfile
from datetime import date, datetime, timedelta

import numpy as np

STATES = [("AL", "01", 33.0, -86.8), ("IL", "17", 41.0, -89.0)]
N_PER_STATE = 12
LAT0, LAT1, LON0, LON1, STEP = 30.6, 43.4, -91.6, -84.0, 0.2


def named_storms(y0: int, y1: int) -> dict:
    """{(state, date): gust} for the planted storms, and the event spec string."""
    out, spec = {}, []
    s1 = date(y1 - 1, 9, 14)   # valid year
    s2 = date(y1, 4, 12)       # test year
    for name, start, st, days in (("Synthia", s1, "AL", 3), ("Testa", s2, "IL", 2)):
        for i in range(days):
            out[(st, start + timedelta(days=i))] = 40.0 - 4 * i
        spec.append(f"{name}|{start}|{start + timedelta(days=days - 1)}|{st}")
    return out, ";".join(spec)


def main(root: str, y0: int = 2017, y1: int = 2019, fh0: int = 12, fh1: int = 14) -> str:
    rnd = random.Random(7)
    counties = []
    for abbr, sfips, lat0, lon0 in STATES:
        for i in range(N_PER_STATE):
            counties.append({"fips": f"{sfips}{2 * i + 1:03d}", "abbr": abbr,
                             "lat": lat0 + rnd.uniform(-1.2, 1.2), "lon": lon0 + rnd.uniform(-1.2, 1.2),
                             "customers": int(rnd.choice([8_000, 20_000, 45_000, 120_000, 400_000])),
                             "sqmi": rnd.uniform(300, 1200), "fragility": rnd.uniform(0.5, 2.0)})

    eag, gz, gh, sh = (os.path.join(root, "raw", d) for d in ("eaglei", "gazetteer", "ghcn/by_year", "shapes"))
    for d in (eag, gz, gh, sh):
        os.makedirs(d, exist_ok=True)

    with open(os.path.join(gz, "counties.txt"), "w") as fh:
        fh.write("USPS\tGEOID\tANSICODE\tNAME\tALAND\tAWATER\tALAND_SQMI\tAWATER_SQMI\tINTPTLAT\tINTPTLONG" + " " * 80 + "\n")
        for c in counties:
            fh.write(f"{c['abbr']}\t{c['fips']}\t00000\tSynthetic {c['fips']} County\t0\t0\t"
                     f"{c['sqmi']:.1f}\t0\t{c['lat']:.6f}\t{c['lon']:.6f}\n")
    with open(os.path.join(eag, "MCC.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["County_FIPS", "Customers"])
        for c in counties:
            w.writerow([int(c["fips"]), c["customers"]])
    _write_shapes(os.path.join(sh, "cb_2020_us_county_500k.zip"), counties)

    stations = []
    for abbr, _, lat0, lon0 in STATES:
        for _ in range(3):
            stations.append((f"USW000{len(stations):05d}", lat0 + rnd.uniform(-1, 1), lon0 + rnd.uniform(-1, 1), True))
    for c in counties:
        stations.append((f"USC00{len(stations):06d}", c["lat"] + rnd.uniform(-0.2, 0.2),
                         c["lon"] + rnd.uniform(-0.2, 0.2), False))
    with open(os.path.join(root, "raw", "ghcn", "ghcnd-stations.txt"), "w") as fh:
        for sid, lat, lon, _ in stations:
            fh.write(f"{sid:<11} {lat:8.4f} {lon:9.4f} {100.0:6.1f} XX SYNTHETIC STATION{'':<20}\n")

    planted, spec = named_storms(y0, y1)
    storm = {}
    d = date(y0 - 1, 12, 1)
    while d <= date(y1, 12, 31):
        for abbr, _, _, _ in STATES:
            season = 1.5 if d.month in (3, 4, 5, 6, 8, 9) else 0.7
            s = rnd.random() < 0.035 * season
            storm[(abbr, d)] = planted.get((abbr, d), rnd.uniform(18, 36) if s else max(0.0, rnd.gauss(9, 3)))
        d += timedelta(days=1)

    # GHCN observed
    for year in range(y0 - 1, y1 + 1):
        rows = []
        d = date(year, 1, 1)
        while d.year == year:
            for sid, lat, lon, is_airport in stations:
                abbr = "AL" if lat < 37 else "IL"
                gust = storm.get((abbr, d), 9.0) + rnd.gauss(0, 2)
                ds = d.strftime("%Y%m%d")
                rows.append([sid, ds, "PRCP", int(max(0, rnd.gauss(25 if gust > 18 else 1, 8)) * 10), "", "", "7", ""])
                tmax = 15 + 12 * math.sin((d.timetuple().tm_yday - 100) / 365 * 2 * math.pi)
                rows.append([sid, ds, "TMAX", int(tmax * 10), "", "", "7", ""])
                rows.append([sid, ds, "TMIN", int((tmax - 10) * 10), "", "", "7", ""])
                if is_airport:
                    rows.append([sid, ds, "WSF5", int(max(gust, 0) * 10), "", "", "W", ""])
                    if rnd.random() < 0.002:
                        rows.append([sid, ds, "WSF5", 9999, "", "X", "W", ""])
            d += timedelta(days=1)
        with open(os.path.join(gh, f"{year}.csv"), "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["ID", "DATE", "ELEMENT", "DATA_VALUE", "M_FLAG", "Q_FLAG", "S_FLAG", "OBS_TIME"])
            w.writerows(rows)

    # HRRR forecasts: run of day d-1 for every day d in the years
    lats = np.arange(LAT0, LAT1 + 1e-9, STEP)
    lons = np.arange(LON0, LON1 + 1e-9, STEP)
    glat, glon = np.meshgrid(lats[::-1], lons, indexing="ij")   # north -> south rows, like GRIB scanning
    al_mask = glat < 37
    d = date(y0, 1, 1)
    frng = np.random.default_rng(11)
    while d <= date(y1, 12, 31):
        run = d - timedelta(days=1)
        g_al = storm[("AL", d)] + frng.normal(0, 3)     # forecast error per storm
        g_il = storm[("IL", d)] + frng.normal(0, 3)
        base = np.where(al_mask, g_al, g_il) + frng.normal(0, 1.5, glat.shape)
        _write_hrrr_run(root, run, fh0, fh1, glat, glon, base, frng)
        d += timedelta(days=1)

    # EAGLE-I outages (actual damage uses the true storm, not the forecast)
    gap_day = date(y0 + 1, 7, 4)
    for year in range(y0, y1 + 1):
        out_col = "sum" if year < y0 + 1 else "customers_out"
        with open(os.path.join(eag, f"eaglei_outages_{year}.csv"), "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["fips_code", "county", "state", out_col, "run_start_time"])
            d = date(year, 1, 1)
            while d.year == year:
                for c in counties:
                    g = storm[(c["abbr"], d)]
                    share = 0.0
                    if g > 18:
                        share = min(0.6, 0.0004 * c["fragility"] * (g - 15) ** 2.2 * rnd.uniform(0.3, 1.7))
                    elif rnd.random() < 0.15:
                        share = rnd.uniform(0.0002, 0.004)
                    if share <= 0:
                        continue
                    peak = c["customers"] * share
                    start = rnd.randint(0, 80)
                    length = rnd.randint(8, 80) if g > 18 else rnd.randint(1, 8)
                    for k in range(start, min(96, start + length)):
                        if d == gap_day and k > 3:
                            break
                        ts = datetime(d.year, d.month, d.day, 6) + timedelta(minutes=15 * k)  # 06Z = local midnight
                        val = int(peak * math.exp(-0.03 * (k - start)))
                        if val <= 0:
                            continue
                        r = [int(c["fips"]), f"Synthetic {c['fips']}", c["abbr"], val, ts.strftime("%Y-%m-%d %H:%M:%S")]
                        w.writerow(r)
                        if rnd.random() < 0.01:
                            w.writerow(r)
                        if rnd.random() < 0.001:
                            w.writerow(r[:3] + [-5, r[4]])
                        if rnd.random() < 0.0005:
                            w.writerow(r[:3] + [c["customers"] * 3, r[4]])
                hb = counties[N_PER_STATE]
                for k in range(96):
                    if d == gap_day and k > 3:
                        break
                    ts = datetime(d.year, d.month, d.day) + timedelta(minutes=15 * k)
                    w.writerow([int(hb["fips"]), "Synthetic heartbeat", "IL", 1, ts.strftime("%Y-%m-%d %H:%M:%S")])
                d += timedelta(days=1)
    with open(os.path.join(root, "events.txt"), "w") as fh:
        fh.write(spec)
    print(f"synthetic fixtures written to {root}; events: {spec}")
    return spec


def _write_shapes(zip_path: str, counties) -> None:
    import shapefile

    shp, shx, dbf = io.BytesIO(), io.BytesIO(), io.BytesIO()
    w = shapefile.Writer(shp=shp, shx=shx, dbf=dbf, shapeType=shapefile.POLYGON)
    w.field("GEOID", "C", size=5)
    w.field("NAME", "C", size=40)
    for c in counties:
        x, y, r = c["lon"], c["lat"], 0.3
        w.poly([[[x - r, y - r], [x - r, y + r], [x + r, y + r], [x + r, y - r], [x - r, y - r]]])
        w.record(c["fips"], f"Synthetic {c['fips']}")
    w.close()
    with zipfile.ZipFile(zip_path, "w") as z:
        for ext, buf in ((".shp", shp), (".shx", shx), (".dbf", dbf)):
            z.writestr("cb_2020_us_county_500k" + ext, buf.getvalue())


def _grib_message(values: np.ndarray, glat, glon) -> bytes:
    import eccodes

    gid = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
    nj, ni = values.shape
    eccodes.codes_set(gid, "Ni", ni)
    eccodes.codes_set(gid, "Nj", nj)
    eccodes.codes_set(gid, "latitudeOfFirstGridPointInDegrees", float(glat[0, 0]))
    eccodes.codes_set(gid, "longitudeOfFirstGridPointInDegrees", float(glon[0, 0]) % 360)
    eccodes.codes_set(gid, "latitudeOfLastGridPointInDegrees", float(glat[-1, -1]))
    eccodes.codes_set(gid, "longitudeOfLastGridPointInDegrees", float(glon[-1, -1]) % 360)
    eccodes.codes_set(gid, "iDirectionIncrementInDegrees", STEP)
    eccodes.codes_set(gid, "jDirectionIncrementInDegrees", STEP)
    eccodes.codes_set(gid, "bitsPerValue", 16)
    eccodes.codes_set_values(gid, values.astype("float64").ravel())
    msg = eccodes.codes_get_message(gid)
    eccodes.codes_release(gid)
    return msg


def _write_hrrr_run(root, run: date, fh0, fh1, glat, glon, base, rng) -> None:
    folder = os.path.join(root, "hrrr", f"hrrr.{run:%Y%m%d}", "conus")
    os.makedirs(folder, exist_ok=True)
    for h in range(fh0, fh1 + 1):
        shape = glat.shape
        gust = np.clip(base + rng.normal(0, 1.0, shape), 0, None)
        fields = [
            ("TMP:2 m above ground:{h} hour fcst", 288 + rng.normal(0, 3, shape)),
            ("GUST:surface:{h} hour fcst", gust),
            ("WIND:10 m above ground:{p}-{h} hour max fcst", gust * 0.7),
            ("APCP:surface:{p}-{h} hour acc fcst", np.clip((gust - 15) * 1.5, 0, None)),
            ("CFRZR:surface:{h} hour fcst", (rng.random(shape) < 0.001).astype(float)),
            ("MXUPHL:5000-2000 m above ground:{p}-{h} hour max fcst", np.clip((gust - 20) * 10, 0, None)),
        ]
        if h in (fh0, fh1):
            fields.append(("ASNOW:surface:0-{h} hour acc fcst", np.zeros(shape) + (0.01 if h == fh1 else 0.0)))
        data, idx, off = bytearray(), [], 0
        stamp = f"{run:%Y%m%d}18"
        for n, (desc, vals) in enumerate(fields, start=1):
            msg = _grib_message(vals, glat, glon)
            idx.append(f"{n}:{off}:d={stamp}:{desc.format(h=h, p=h - 1)}:")
            data += msg
            off += len(msg)
        path = os.path.join(folder, f"hrrr.t18z.wrfsfcf{h:02d}.grib2")
        with open(path, "wb") as fh:
            fh.write(data)
        with open(path + ".idx", "w") as fh:
            fh.write("\n".join(idx) + "\n")


if __name__ == "__main__":
    a = sys.argv[1:]
    root = a[0] if a else "data_synthetic"
    years = (int(a[1]), int(a[2])) if len(a) > 2 else (2017, 2019)
    fhs = (int(a[3]), int(a[4])) if len(a) > 4 else (12, 14)
    main(root, *years, *fhs)
