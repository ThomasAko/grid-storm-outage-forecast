"""County-day weather from NOAA GHCN-Daily station observations.

GHCN-Daily is "long": one row per station, day and element (~35M rows per
year worldwide). We:
  1. keep US stations, quality-passed values and the elements we need;
  2. pivot to one row per station-day in SI units;
  3. link every county centroid to the stations within `station_radius_km`
     using a 1-degree grid so the spatial join stays a cheap equi-join;
  4. summarize per county-day: worst gust, heaviest rain, etc.

Stations that report wind are much sparser than rain gauges, so each
statistic only uses stations that report that element.
"""
from __future__ import annotations

import math

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .config import GHCN_ELEMENTS, PipelineConfig

GHCN_SCHEMA = T.StructType([
    T.StructField("ID", T.StringType()),
    T.StructField("DATE", T.StringType()),
    T.StructField("ELEMENT", T.StringType()),
    T.StructField("DATA_VALUE", T.StringType()),
    T.StructField("M_FLAG", T.StringType()),
    T.StructField("Q_FLAG", T.StringType()),
    T.StructField("S_FLAG", T.StringType()),
    T.StructField("OBS_TIME", T.StringType()),
])

EARTH_RADIUS_KM = 6371.0


def read_stations(spark: SparkSession, cfg: PipelineConfig) -> DataFrame:
    """Parse the fixed-width ghcnd-stations.txt (US stations only)."""
    txt = spark.read.text(cfg.ghcn_stations)
    v = F.col("value")
    st = txt.select(
        F.trim(v.substr(1, 11)).alias("station_id"),
        F.trim(v.substr(13, 8)).alias("lat_txt"),
        F.trim(v.substr(22, 9)).alias("lon_txt"),
    ).select("station_id", F.expr("try_cast(lat_txt AS DOUBLE)").alias("st_lat"),
             F.expr("try_cast(lon_txt AS DOUBLE)").alias("st_lon"))
    return st.filter(F.col("station_id").startswith("US") & F.col("st_lat").isNotNull())


def read_observations(spark: SparkSession, cfg: PipelineConfig) -> DataFrame:
    """Read the yearly CSVs; works whether or not the files carry a header."""
    paths = [f"{cfg.ghcn_by_year}/{y}.csv" for y in cfg.years]
    # Include the year before the first so 30-day antecedent rain is complete.
    paths = [f"{cfg.ghcn_by_year}/{min(cfg.years) - 1}.csv"] + paths
    obs = (spark.read.option("header", False).schema(GHCN_SCHEMA).csv(paths)
           .filter(F.col("ID") != "ID"))                       # drop header rows if present
    elements = list(GHCN_ELEMENTS)
    obs = obs.filter(
        F.col("ID").startswith("US")
        & F.col("ELEMENT").isin(elements)
        & (F.col("Q_FLAG").isNull() | (F.trim(F.col("Q_FLAG")) == ""))   # failed QC -> drop
    )
    scale = F.lit(None).cast("double")
    for element, factor in GHCN_ELEMENTS.items():
        scale = F.when(F.col("ELEMENT") == element, F.lit(factor)).otherwise(scale)
    return obs.select(
        F.col("ID").alias("station_id"),
        F.to_date(F.expr("try_to_timestamp(`DATE`, 'yyyyMMdd')")).alias("date"),
        F.col("ELEMENT").alias("element"),
        (F.expr("try_cast(`DATA_VALUE` AS DOUBLE)") * scale).alias("value"),
    ).filter(F.col("value").isNotNull() & F.col("date").isNotNull())


def station_days(obs: DataFrame) -> DataFrame:
    """One row per station-day, one column per element, plus a combined gust."""
    wide = obs.groupBy("station_id", "date").pivot("element", list(GHCN_ELEMENTS)).agg(F.max("value"))
    # Peak wind: the strongest of the gust-type measurements the station has.
    wide = wide.withColumn("gust", F.greatest("WSFG", "WSF5", "WSF2"))
    # Sanity bounds (m/s, mm, degC) against unit/keying errors.
    wide = (wide
            .withColumn("gust", F.when(F.col("gust") <= 90, F.col("gust")))
            .withColumn("PRCP", F.when(F.col("PRCP") <= 1000, F.col("PRCP")))
            .withColumn("TMAX", F.when(F.col("TMAX").between(-60, 60), F.col("TMAX")))
            .withColumn("TMIN", F.when(F.col("TMIN").between(-60, 60), F.col("TMIN"))))
    return wide


def county_station_links(counties: DataFrame, stations: DataFrame, radius_km: float) -> DataFrame:
    """Pairs (fips, station_id, dist_km) within radius, via a 1-degree grid.

    A cross join of ~3,200 counties with ~60,000 US stations is ~190M pairs;
    bucketing both sides into 1-degree cells and joining each county to its
    own and neighbouring cells cuts that to a few hundred thousand.
    """
    reach = int(math.ceil(radius_km / 38.0))  # 1 degree of longitude is >= ~38 km up to 70N (Alaska)
    offsets = F.array(*[F.lit(i) for i in range(-reach, reach + 1)])
    c = (counties.select("fips", "lat", "lon").filter(F.col("lat").isNotNull())
         .withColumn("dlat", F.explode(offsets))
         .withColumn("dlon", F.explode(offsets))
         .withColumn("cell_lat", F.floor("lat").cast("int") + F.col("dlat"))
         .withColumn("cell_lon", F.floor("lon").cast("int") + F.col("dlon"))
         .drop("dlat", "dlon"))
    s = (stations.withColumn("cell_lat", F.floor("st_lat").cast("int"))
         .withColumn("cell_lon", F.floor("st_lon").cast("int")))
    pairs = c.join(s, ["cell_lat", "cell_lon"])
    lat1, lat2 = F.radians("lat"), F.radians("st_lat")
    dlat = lat2 - lat1
    dlon = F.radians("st_lon") - F.radians("lon")
    a = F.sin(dlat / 2) ** 2 + F.cos(lat1) * F.cos(lat2) * F.sin(dlon / 2) ** 2
    dist = 2 * EARTH_RADIUS_KM * F.asin(F.sqrt(a))
    return (pairs.withColumn("dist_km", dist).filter(F.col("dist_km") <= radius_km)
            .select("fips", "station_id", "dist_km"))


def county_day_weather(sd: DataFrame, links: DataFrame) -> DataFrame:
    """Aggregate station-days to county-days."""
    j = sd.join(F.broadcast(links), "station_id")
    flag = lambda c: F.max(F.coalesce(F.col(c), F.lit(0.0)))  # noqa: E731
    return j.groupBy("fips", "date").agg(
        F.max("gust").alias("gust_max_ms"),
        F.max("AWND").alias("wind_avg_max_ms"),
        F.avg("PRCP").alias("prcp_mean_mm"),
        F.max("PRCP").alias("prcp_max_mm"),
        F.max("SNOW").alias("snow_max_mm"),
        F.max("SNWD").alias("snow_depth_max_mm"),
        F.max("TMAX").alias("tmax_c"),
        F.min("TMIN").alias("tmin_c"),
        flag("WT03").alias("thunder"),
        flag("WT06").alias("glaze"),
        flag("WT11").alias("damaging_wind"),
        F.countDistinct("station_id").alias("n_stations"),
        F.count("gust").alias("n_wind_stations"),
    )
