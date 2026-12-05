"""Silver: clima horario por aeropuerto (una fila por aeropuerto y hora local).

Con timezone=auto la API devuelve la hora local del aeropuerto, igual que los
horarios de flights.csv, así que la unión es por (aeropuerto, fecha, hora local).
precipitation y snowfall son la suma de la hora ANTERIOR: el registro de las 14:00
cubre 13:00-14:00. Un vuelo que sale a las 14:35 se une con el registro de las
14:00, la última hora completa antes de la salida (no usa información futura).
"""

from __future__ import annotations

from typing import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from flights_pipeline.common.delta_io import replace_range, set_comments
from flights_pipeline.common.frames import latest_per_key
from flights_pipeline.common.quality import Check, run_checks
from flights_pipeline.config import PipelineConfig

KEY = ["airport_code", "weather_local_ts"]


def response_schema(variables: Sequence[str]) -> T.StructType:
    hourly = [T.StructField("time", T.ArrayType(T.StringType()))]
    hourly += [T.StructField(v, T.ArrayType(T.DoubleType())) for v in variables]
    return T.StructType(
        [
            T.StructField("latitude", T.DoubleType()),
            T.StructField("longitude", T.DoubleType()),
            T.StructField("elevation", T.DoubleType()),
            T.StructField("utc_offset_seconds", T.IntegerType()),
            T.StructField("timezone", T.StringType()),
            T.StructField("hourly", T.StructType(hourly)),
        ]
    )


def transform_weather(bronze: DataFrame, variables: Sequence[str]) -> DataFrame:
    parsed = bronze.select(
        "airport_code",
        "_ingested_at",
        F.from_json("response_json", response_schema(variables)).alias("j"),
    )
    exploded = parsed.select(
        "airport_code",
        "_ingested_at",
        F.col("j.latitude").alias("grid_latitude"),
        F.col("j.longitude").alias("grid_longitude"),
        F.col("j.timezone").alias("timezone"),
        F.col("j.hourly").alias("h"),
        F.posexplode("j.hourly.time").alias("pos", "time_local"),
    )
    df = exploded.select(
        "airport_code",
        F.expr("to_timestamp_ntz(time_local, \"yyyy-MM-dd'T'HH:mm\")").alias("weather_local_ts"),
        *[F.col(f"h.{v}")[F.col("pos")].alias(v) for v in variables],
        "timezone",
        "grid_latitude",
        "grid_longitude",
        "_ingested_at",
    )
    df = (
        df.withColumn("weather_date", F.to_date("weather_local_ts"))
        .withColumn("weather_hour", F.hour("weather_local_ts"))
    )
    # En el cambio de horario de otoño la hora local se repite: queda una sola fila.
    return latest_per_key(df, KEY)


WEATHER_CHECKS = [
    Check("timestamp_parsed", "weather_local_ts IS NULL"),
    Check("temperature_in_range", "temperature_2m NOT BETWEEN -60 AND 60"),
    Check("precipitation_non_negative", "precipitation < 0"),
    Check("snowfall_non_negative", "snowfall < 0"),
    Check("wind_non_negative", "wind_speed_10m < 0 OR wind_gusts_10m < 0"),
    Check("cloud_cover_in_range", "cloud_cover NOT BETWEEN 0 AND 100"),
    Check("temperature_not_null", "temperature_2m IS NULL", severity="warn"),
]


def build_weather(spark: SparkSession, cfg: PipelineConfig) -> None:
    variables = cfg.section("open_meteo")["hourly_variables"]
    bronze = spark.table(cfg.table("bronze", "weather_raw")).where(
        (F.col("period_end") >= F.lit(cfg.start_iso)) & (F.col("period_start") <= F.lit(cfg.end_iso))
    )
    df = transform_weather(bronze, variables).where(
        F.col("weather_date").between(cfg.start_iso, cfg.end_iso)
    ).drop("_ingested_at")
    run_checks(spark, cfg, df, "silver.weather_hourly", WEATHER_CHECKS, unique_key=KEY)
    target = cfg.table("silver", "weather_hourly")
    replace_range(spark, df, target, "weather_date", cfg.start_iso, cfg.end_iso)
    set_comments(
        spark, target,
        "Silver: clima horario (reanálisis ERA5 vía Open-Meteo) por aeropuerto y hora LOCAL. "
        "Es una aproximación de grilla (~25 km), no una medición de estación.",
        {
            "weather_local_ts": "Hora local del aeropuerto (sin zona horaria)",
            "weather_date": "Fecha local",
            "weather_hour": "Hora local (0-23); clave de unión con la hora de salida programada",
            "temperature_2m": "Temperatura a 2 m (°C), instantánea",
            "precipitation": "Precipitación (mm) acumulada en la hora ANTERIOR",
            "snowfall": "Nieve (cm) acumulada en la hora ANTERIOR",
            "wind_speed_10m": "Viento a 10 m (km/h), instantáneo",
            "wind_gusts_10m": "Ráfagas a 10 m (km/h), máximo de la hora anterior",
            "cloud_cover": "Nubosidad total (%)",
            "grid_latitude": "Latitud de la celda de la grilla ERA5 usada",
            "grid_longitude": "Longitud de la celda de la grilla ERA5 usada",
        },
    )
