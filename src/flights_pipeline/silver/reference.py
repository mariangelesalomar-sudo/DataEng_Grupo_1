"""Silver: aerolíneas y aeropuertos (tablas de referencia de F1)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from flights_pipeline.common.delta_io import overwrite_table, set_comments
from flights_pipeline.common.frames import clean_code, clean_text, latest_per_key, try_cast
from flights_pipeline.common.quality import Check, run_checks
from flights_pipeline.config import PipelineConfig


def transform_airlines(bronze: DataFrame) -> DataFrame:
    df = bronze.select(
        clean_code("IATA_CODE").alias("airline_code"),
        clean_text("AIRLINE").alias("airline_name"),
        "_ingested_at",
    ).where(F.col("airline_code").isNotNull())
    return latest_per_key(df, ["airline_code"]).drop("_ingested_at")


def transform_airports(bronze: DataFrame) -> DataFrame:
    df = bronze.select(
        clean_code("IATA_CODE").alias("airport_code"),
        clean_text("AIRPORT").alias("airport_name"),
        clean_text("CITY").alias("city"),
        clean_code("STATE").alias("state"),
        clean_code("COUNTRY").alias("country"),
        try_cast("LATITUDE", "DOUBLE").alias("latitude"),
        try_cast("LONGITUDE", "DOUBLE").alias("longitude"),
        "_ingested_at",
    ).where(F.col("airport_code").isNotNull())
    df = df.withColumn(
        "has_coordinates", F.col("latitude").isNotNull() & F.col("longitude").isNotNull()
    )
    return latest_per_key(df, ["airport_code"]).drop("_ingested_at")


AIRLINE_CHECKS = [
    Check("airline_code_is_2_chars", "length(airline_code) <> 2"),
    Check("airline_name_not_null", "airline_name IS NULL"),
]

AIRPORT_CHECKS = [
    Check("airport_code_is_iata", "NOT airport_code RLIKE '^[A-Z]{3}$'"),
    Check("latitude_in_range", "latitude NOT BETWEEN -90 AND 90"),
    Check("longitude_in_range", "longitude NOT BETWEEN -180 AND 180"),
    # Hay 3 aeropuertos sin coordenadas en airports.csv: se informa, no bloquea.
    Check("has_coordinates", "NOT has_coordinates", severity="warn"),
]


def build_reference(spark: SparkSession, cfg: PipelineConfig) -> None:
    airlines = transform_airlines(spark.table(cfg.table("bronze", "airlines")))
    run_checks(spark, cfg, airlines, "silver.airlines", AIRLINE_CHECKS, unique_key=["airline_code"])
    overwrite_table(airlines, cfg.table("silver", "airlines"))
    set_comments(
        spark, cfg.table("silver", "airlines"), "Silver: aerolíneas (una fila por código IATA).",
        {"airline_code": "Código IATA de la aerolínea (PK)", "airline_name": "Nombre de la aerolínea"},
    )

    airports = transform_airports(spark.table(cfg.table("bronze", "airports")))
    run_checks(spark, cfg, airports, "silver.airports", AIRPORT_CHECKS, unique_key=["airport_code"])
    overwrite_table(airports, cfg.table("silver", "airports"))
    set_comments(
        spark, cfg.table("silver", "airports"), "Silver: aeropuertos (una fila por código IATA).",
        {
            "airport_code": "Código IATA del aeropuerto (PK)",
            "latitude": "Latitud en grados decimales",
            "longitude": "Longitud en grados decimales",
            "has_coordinates": "True si el aeropuerto tiene latitud y longitud",
        },
    )
