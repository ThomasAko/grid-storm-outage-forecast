"""Pipeline configuration.

Every step reads the same `PipelineConfig`. Paths point at a local folder for
development, at S3 on AWS Glue, or at a Unity Catalog volume on Databricks.
Any field can be overridden with a `--<field> value` job argument.

Business parameters (thresholds, costs) live here too, so the assumptions behind
the dollar figures are in one reviewable place rather than scattered in code.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field, fields
import json
import os


# Figshare file ids for the EAGLE-I dataset
# (https://doi.org/10.6084/m9.figshare.24237376). Download URL pattern:
# https://ndownloader.figshare.com/files/<id>
EAGLEI_FIGSHARE_FILES = {
    "eaglei_outages_2014.csv": 42547717,
    "eaglei_outages_2015.csv": 42547822,
    "eaglei_outages_2016.csv": 42547825,
    "eaglei_outages_2017.csv": 42547828,
    "eaglei_outages_2018.csv": 42547879,
    "eaglei_outages_2019.csv": 42547885,
    "eaglei_outages_2020.csv": 42547894,
    "eaglei_outages_2021.csv": 42547891,
    "eaglei_outages_2022.csv": 42547897,
    "eaglei_outages_2023.csv": 44574907,
    "eaglei_outages_2024.csv": 53581661,
    "eaglei_outages_2025.csv": 62164877,
    "MCC.csv": 42547708,
    "coverage_history.csv": 42547714,
    "DQI.csv": 42547705,
}

# 2020 county gazetteer: uses the pre-2022 Connecticut county FIPS codes that
# EAGLE-I also uses (the 2022+ files switch CT to planning regions).
GAZETTEER_URL = (
    "https://www2.census.gov/geo/docs/maps-data/data/gazetteer/"
    "2020_Gazetteer/2020_Gaz_counties_national.zip"
)

# GHCN-Daily elements kept, with the factor that converts stored integers to
# SI units (GHCN stores tenths of mm, tenths of degC, tenths of m/s).
GHCN_ELEMENTS = {
    "PRCP": 0.1,   # precipitation, mm
    "SNOW": 1.0,   # snowfall, mm
    "SNWD": 1.0,   # snow depth, mm
    "TMAX": 0.1,   # degC
    "TMIN": 0.1,   # degC
    "AWND": 0.1,   # average wind speed, m/s
    "WSF2": 0.1,   # fastest 2-minute wind, m/s
    "WSF5": 0.1,   # fastest 5-second wind, m/s
    "WSFG": 0.1,   # peak gust, m/s
    "WT03": 1.0,   # thunder (flag)
    "WT06": 1.0,   # glaze / rime (flag)
    "WT11": 1.0,   # high or damaging winds (flag)
}


# NOAA HRRR forecast archive on AWS Open Data (GRIB2, us-east-1, public).
HRRR_BASE_URL = "https://noaa-hrrr-bdp-pds.s3.amazonaws.com"

# Census 2020 cartographic county boundaries (same pre-2022 CT codes as EAGLE-I).
COUNTY_SHAPES_URL = "https://www2.census.gov/geo/tiger/GENZ2020/shp/cb_2020_us_county_500k.zip"

# Named storms for the case studies: (name, first local day, last local day, states).
EVENTS = (
    ("Ida", "2021-08-29", "2021-09-02", ("LA", "MS")),
    ("Ian", "2022-09-28", "2022-10-01", ("FL", "SC", "NC")),
    ("Beryl", "2024-07-08", "2024-07-10", ("TX", "LA")),
    ("Helene", "2024-09-26", "2024-09-29", ("FL", "GA", "SC", "NC", "TN", "VA")),
    ("Milton", "2024-10-09", "2024-10-12", ("FL",)),
)


@dataclass
class PipelineConfig:
    # ---- locations -------------------------------------------------------
    data_root: str = "data"                      # local dir, s3://bucket or /Volumes/...
    ghcn_by_year: str = "data/raw/ghcn/by_year"  # s3://noaa-ghcn-pds/csv/by_year on AWS
    ghcn_stations: str = "data/raw/ghcn/ghcnd-stations.txt"
    hrrr_base: str = HRRR_BASE_URL               # or a local folder with the same layout (tests)
    catalog_db: str = ""                         # Glue database (AWS); empty = plain parquet
    # Databricks Unity Catalog: tables become <catalog>.<layer schema>.<table>
    uc_catalog: str = ""
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"
    table_format: str = "delta"                  # "parquet" only for local tests of the UC path
    # MLflow: "auto" = use it when installed; "on" / "off" to force
    mlflow: str = "auto"
    mlflow_experiment: str = ""                  # e.g. /Users/<you>/storm-outage-forecast
    model_prefix: str = "storm_outage"           # registered models: <prefix>_<component>

    # ---- scope -----------------------------------------------------------
    # HRRR has full day-ahead forecasts (36 h runs) from 12 July 2018 onward,
    # so modelling starts in August 2018.
    years: tuple = tuple(range(2018, 2025))
    start_date: str = "2018-08-01"
    train_end_year: int = 2021                   # train: years <= this
    valid_years: tuple = (2022,)                 # tuning (wind-rule threshold)
    test_years: tuple = (2023, 2024)             # held out, reported once
    # Optional date-based split (overrides the year-based one when set), e.g.
    # valid_start 2024-01-01 and test_start 2024-07-01 for a two-year demo.
    valid_start: str = ""
    test_start: str = ""

    # ---- cleaning --------------------------------------------------------
    # A date is a national "collection gap" when fewer than this share of the
    # 96 quarter-hour runs exist anywhere in the data; those dates are dropped
    # rather than read as "no outages".
    min_run_share: float = 0.80
    # Readings above customers * this factor are treated as parser errors.
    max_out_ratio: float = 1.05

    # ---- weather ---------------------------------------------------------
    station_radius_km: float = 60.0              # GHCN stations linked to a county
    hrrr_cycle: int = 18                         # run of day d-1 used for day d (UTC hour)
    hrrr_first_fh: int = 12                      # forecast hours 12..36 of the 18Z run
    hrrr_last_fh: int = 36                       #   = 06Z day d .. 06Z day d+1
    hrrr_partitions: int = 200                   # Spark tasks for the forecast download
    hrrr_hour_step: int = 1                      # 3 = read every 3rd forecast hour (faster demo runs)
    hrrr_batch_days: int = 60                    # forecast days written per batch (resumable progress)

    # ---- severity levels: peak customers out at the same time -------------
    # (business assumption; crew workload grows with customers out)
    severity_thresholds: tuple = (1_000, 5_000, 25_000, 100_000)

    # ---- model -----------------------------------------------------------
    gbt_max_iter: int = 120
    gbt_max_depth: int = 6
    gbt_step_size: float = 0.1
    neg_sample_rate: float = 0.2
    seed: int = 42

    # ---- crew allocation: ILLUSTRATIVE defaults ---------------------------
    # Placeholders for a utility or mutual-assistance group to replace with
    # its own numbers; the allocation step also reports a sensitivity grid.
    crews_per_division: int = 100                # crews available per Census division per day
    crew_cost_per_day: float = 15_000.0          # USD per pre-staged crew per day
    value_per_customer_hour: float = 10.0        # USD per customer-hour of interruption avoided
    max_speedup: float = 0.30                    # share of customer-hours avoidable with ample crews
    ch_avoided_per_crew: float = 5_000.0         # customer-hours one pre-staged crew avoids when damage is plentiful
    retrain_case_studies: str = "yes"            # retrain without the event year when it was in training
    # Case-study storms; empty = EVENTS above. Format: "Name|start|end|ST/ST;Name|..."
    events: str = ""

    extra: dict = field(default_factory=dict)

    # ---- helpers ---------------------------------------------------------
    def path(self, *parts: str) -> str:
        return "/".join([self.data_root.rstrip("/"), *parts])

    @property
    def raw_eaglei(self) -> str:
        return self.path("raw", "eaglei")

    @property
    def raw_gazetteer(self) -> str:
        return self.path("raw", "gazetteer")

    @property
    def raw_shapes(self) -> str:
        return self.path("raw", "shapes")

    def curated(self, table: str) -> str:
        return self.path("curated", table)

    def to_json(self) -> str:
        return json.dumps(asdict(self), default=list, indent=2)

    @classmethod
    def from_args(cls, args: dict) -> "PipelineConfig":
        """Build from job arguments (Glue and Databricks pass everything as text)."""
        cfg = cls()
        if args.get("data_root"):
            cfg.data_root = args["data_root"]
            if cfg.data_root.startswith("s3://"):
                cfg.ghcn_by_year = "s3://noaa-ghcn-pds/csv/by_year"
                cfg.ghcn_stations = "s3://noaa-ghcn-pds/ghcnd-stations.txt"
            else:
                cfg.ghcn_by_year = cfg.path("raw", "ghcn", "by_year")
                cfg.ghcn_stations = cfg.path("raw", "ghcn", "ghcnd-stations.txt")
        for f in fields(cls):
            if f.name in ("data_root", "extra") or args.get(f.name) in (None, ""):
                continue
            current = getattr(cfg, f.name)
            text = str(args[f.name])
            if isinstance(current, tuple):
                value = _parse_years(text) if f.name.endswith("years") else tuple(
                    type(current[0])(x) for x in text.split(","))
            elif isinstance(current, bool):
                value = text.lower() in ("1", "true", "yes")
            elif isinstance(current, int):
                value = int(text)
            elif isinstance(current, float):
                value = float(text)
            else:
                value = text
            setattr(cfg, f.name, value)
        return cfg

    def in_test(self, day: str) -> bool:
        """Is this date (YYYY-MM-DD) in the held-out test period?"""
        if self.test_start:
            return day >= self.test_start
        return int(day[:4]) in self.test_years

    def event_list(self) -> tuple:
        if not self.events:
            return EVENTS
        out = []
        for item in self.events.split(";"):
            name, start, end, states = item.split("|")
            out.append((name, start, end, tuple(states.split("/"))))
        return tuple(out)

    @staticmethod
    def arg_names() -> list[str]:
        return [f.name for f in fields(PipelineConfig) if f.name != "extra"]


def _parse_years(text: str) -> tuple:
    """'2015-2018' -> (2015..2018); '2022,2023' -> (2022, 2023)."""
    text = str(text).strip()
    if "-" in text and "," not in text:
        lo, hi = text.split("-")
        return tuple(range(int(lo), int(hi) + 1))
    return tuple(int(y) for y in text.split(",") if y.strip())


def env_args() -> dict:
    """Arguments from OF_* environment variables (local runs)."""
    return {k[3:].lower(): v for k, v in os.environ.items() if k.startswith("OF_")}
