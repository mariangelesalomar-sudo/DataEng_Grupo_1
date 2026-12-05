"""Silver: vuelos tipados, validados y con clave única.

Particularidad conocida del dataset: en octubre de 2015 los aeropuertos vienen con
códigos numéricos de 5 dígitos (ID de BTS) en vez de IATA. Esas filas no se pueden
unir con airports ni con el clima: van a silver.flights_quarantine con su motivo.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from flights_pipeline.common.audit import log_load
from flights_pipeline.common.delta_io import replace_range, set_comments
from flights_pipeline.common.frames import (
    clean_code,
    clean_text,
    hhmm_hour,
    hhmm_minute_of_day,
    latest_per_key,
    surrogate_key,
    try_cast,
)
from flights_pipeline.common.quality import Check, run_checks
from flights_pipeline.config import PipelineConfig

BUSINESS_KEY = ["flight_date", "airline_code", "flight_number", "origin_airport", "scheduled_departure_hhmm"]

INT_COLUMNS = {
    "FLIGHT_NUMBER": "flight_number",
    "SCHEDULED_DEPARTURE": "scheduled_departure_hhmm",
    "SCHEDULED_ARRIVAL": "scheduled_arrival_hhmm",
    "SCHEDULED_TIME": "scheduled_time",
    "DISTANCE": "distance",
    "DEPARTURE_TIME": "departure_time_hhmm",
    "DEPARTURE_DELAY": "departure_delay",
    "TAXI_OUT": "taxi_out",
    "WHEELS_OFF": "wheels_off_hhmm",
    "ELAPSED_TIME": "elapsed_time",
    "AIR_TIME": "air_time",
    "WHEELS_ON": "wheels_on_hhmm",
    "TAXI_IN": "taxi_in",
    "ARRIVAL_TIME": "arrival_time_hhmm",
    "ARRIVAL_DELAY": "arrival_delay",
    "AIR_SYSTEM_DELAY": "air_system_delay",
    "SECURITY_DELAY": "security_delay",
    "AIRLINE_DELAY": "airline_delay",
    "LATE_AIRCRAFT_DELAY": "late_aircraft_delay",
    "WEATHER_DELAY": "weather_delay",
}

IATA = "^[A-Z]{3}$"


def transform_flights(bronze: DataFrame, delay_threshold: int = 15) -> DataFrame:
    """Tipa y conforma. Agrega `_quarantine_reason` (null = fila válida)."""
    year, month, day = (try_cast(c, "INT") for c in ("YEAR", "MONTH", "DAY"))
    valid_parts = year.between(1900, 2100) & month.between(1, 12) & day.between(1, 31)
    df = bronze.select(
        F.when(valid_parts, F.make_date(year, month, day)).alias("flight_date"),
        try_cast("DAY_OF_WEEK", "INT").alias("day_of_week"),
        clean_code("AIRLINE").alias("airline_code"),
        clean_code("TAIL_NUMBER").alias("tail_number"),
        clean_code("ORIGIN_AIRPORT").alias("origin_airport"),
        clean_code("DESTINATION_AIRPORT").alias("destination_airport"),
        *[try_cast(src, "DOUBLE").cast("int").alias(dst) for src, dst in INT_COLUMNS.items()],
        F.coalesce(try_cast("DIVERTED", "INT") == 1, F.lit(False)).alias("is_diverted"),
        F.coalesce(try_cast("CANCELLED", "INT") == 1, F.lit(False)).alias("is_cancelled"),
        clean_code("CANCELLATION_REASON").alias("cancellation_reason"),
        "_source_file",
        "_ingested_at",
        F.col("_batch_id").alias("_bronze_batch_id"),
    )
    df = (
        df.withColumn("scheduled_departure_hour", hhmm_hour("scheduled_departure_hhmm"))
        .withColumn("scheduled_departure_minute_of_day", hhmm_minute_of_day("scheduled_departure_hhmm"))
        .withColumn("scheduled_arrival_hour", hhmm_hour("scheduled_arrival_hhmm"))
        .withColumn(
            "is_arrival_delayed_15",
            F.when(F.col("is_cancelled") | F.col("is_diverted"), None).otherwise(
                F.col("arrival_delay") >= delay_threshold
            ),
        )
        .withColumn(
            "_quarantine_reason",
            F.when(F.col("flight_date").isNull(), "invalid_date")
            .when(F.col("airline_code").isNull(), "missing_airline")
            .when(F.col("flight_number").isNull(), "missing_flight_number")
            .when(
                ~F.coalesce(F.col("origin_airport").rlike(IATA), F.lit(False))
                | ~F.coalesce(F.col("destination_airport").rlike(IATA), F.lit(False)),
                "non_iata_airport_code",
            )
            .when(
                ~F.coalesce(F.col("scheduled_departure_hhmm").between(0, 2400), F.lit(False)),
                "invalid_scheduled_departure",
            ),
        )
    )
    df = latest_per_key(df, BUSINESS_KEY)
    return df.withColumn(
        "flight_id",
        surrogate_key(*[F.col(c).cast("string") for c in BUSINESS_KEY]),
    )


FLIGHT_CHECKS = [
    Check("airline_exists", "NOT _airline_known"),
    Check("origin_exists", "NOT _origin_known", severity="warn"),
    Check("destination_exists", "NOT _destination_known", severity="warn"),
    Check("distance_positive", "distance IS NULL OR distance <= 0"),
    Check("scheduled_time_positive", "scheduled_time <= 0", severity="warn"),
    # DAY_OF_WEEK del dataset: 1 = lunes ... 7 = domingo; weekday(): 0 = lunes.
    Check("day_of_week_matches_date", "day_of_week <> weekday(flight_date) + 1"),
    Check("completed_has_arrival_delay", "NOT is_cancelled AND NOT is_diverted AND arrival_delay IS NULL", severity="warn"),
    Check("cancelled_has_no_arrival", "is_cancelled AND arrival_time_hhmm IS NOT NULL", severity="warn"),
]


def build_flights(spark: SparkSession, cfg: PipelineConfig) -> None:
    threshold = cfg.section("ml")["target_delay_minutes"]
    all_rows = transform_flights(spark.table(cfg.table("bronze", "flights")), threshold).where(
        F.col("flight_date").between(cfg.start_iso, cfg.end_iso)
    )
    all_rows = all_rows.cache()
    valid = all_rows.where(F.col("_quarantine_reason").isNull()).drop("_quarantine_reason")
    quarantine = all_rows.where(F.col("_quarantine_reason").isNotNull())

    airlines = spark.table(cfg.table("silver", "airlines")).select(F.col("airline_code").alias("_a"))
    airports = spark.table(cfg.table("silver", "airports")).select("airport_code")
    flagged = (
        valid.join(airlines, valid.airline_code == airlines._a, "left")
        .withColumn("_airline_known", F.col("_a").isNotNull())
        .join(airports.withColumnRenamed("airport_code", "_o"), F.col("origin_airport") == F.col("_o"), "left")
        .withColumn("_origin_known", F.col("_o").isNotNull())
        .join(airports.withColumnRenamed("airport_code", "_d"), F.col("destination_airport") == F.col("_d"), "left")
        .withColumn("_destination_known", F.col("_d").isNotNull())
    )
    run_checks(spark, cfg, flagged, "silver.flights", FLIGHT_CHECKS, unique_key=BUSINESS_KEY)

    replace_range(spark, valid, cfg.table("silver", "flights"), "flight_date", cfg.start_iso, cfg.end_iso)
    replace_range(
        spark, quarantine, cfg.table("silver", "flights_quarantine"), "flight_date", cfg.start_iso, cfg.end_iso
    )

    counts = {r["_quarantine_reason"] or "valid": r["count"] for r in all_rows.groupBy("_quarantine_reason").count().collect()}
    log_load(spark, cfg, "silver", "flights", cfg.table("silver", "flights"), counts.get("valid", 0), f"counts={counts}")
    all_rows.unpersist()

    set_comments(
        spark, cfg.table("silver", "flights"),
        "Silver: vuelos programados de 2015 tipados y validados. Una fila por "
        "(flight_date, airline_code, flight_number, origin_airport, scheduled_departure_hhmm). "
        "Los horarios HHMM son hora local del aeropuerto.",
        {
            "flight_id": "Clave subrogada determinística (xxhash64 de la clave de negocio)",
            "flight_date": "Fecha del vuelo",
            "scheduled_departure_hhmm": "Salida programada, HHMM hora local del origen",
            "scheduled_departure_hour": "Hora (0-23) de la salida programada, para unir con el clima",
            "departure_delay": "Retraso de salida en minutos (negativo = adelantado)",
            "arrival_delay": "Retraso de llegada en minutos",
            "is_arrival_delayed_15": "Llegada con 15 min o más de retraso; null si cancelado o desviado",
        },
    )
    set_comments(
        spark, cfg.table("silver", "flights_quarantine"),
        "Silver: vuelos que no pasaron la validación, con el motivo en _quarantine_reason "
        "(p. ej. códigos numéricos de aeropuerto de octubre de 2015).",
    )
