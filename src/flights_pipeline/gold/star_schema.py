"""Gold A: modelo estrella de puntualidad.

Grano de fact_flights: un vuelo programado (incluye cancelados y desviados).
Claves: subrogadas determinísticas (xxhash64 de la clave natural); -1 = miembro
"desconocido" de cada dimensión, para que todo vuelo se pueda unir con todas.
"""

from __future__ import annotations

import itertools

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from flights_pipeline.common.delta_io import merge_upsert, overwrite_table, replace_range, set_comments
from flights_pipeline.common.frames import date_key, surrogate_key
from flights_pipeline.common.quality import Check, run_checks
from flights_pipeline.config import PipelineConfig
from flights_pipeline.gold import weather_categories as wc

UNKNOWN_KEY = -1
WEATHER_COLS = ["temperature_2m", "precipitation", "snowfall", "wind_speed_10m", "wind_gusts_10m", "cloud_cover"]
CATEGORY_COLS = list(wc.CATEGORY_VALUES)


# ----------------------------------------------------------------- dimensiones
def build_dim_date(spark: SparkSession, start: str, end: str, holidays: DataFrame | None) -> DataFrame:
    dates = spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS full_date")
    df = dates.select(
        date_key("full_date").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.dayofmonth("full_date").alias("day_of_month"),
        (F.weekday("full_date") + 1).alias("day_of_week"),  # 1 = lunes, como flights.csv
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.weekofyear("full_date").alias("week_of_year"),
        (F.weekday("full_date") >= 5).alias("is_weekend"),
    )
    if holidays is None:
        return df.withColumn("is_holiday", F.lit(None).cast("boolean")).withColumn(
            "holiday_name", F.lit(None).cast("string")
        )
    h = holidays.where("is_federal").select(F.col("holiday_date").alias("full_date"), "holiday_name")
    return df.join(h, "full_date", "left").withColumn("is_holiday", F.col("holiday_name").isNotNull())


def build_dim_airline(airlines: DataFrame) -> DataFrame:
    known = airlines.select(
        surrogate_key("airline_code").alias("airline_key"), "airline_code", "airline_name"
    )
    unknown = known.sparkSession.createDataFrame(
        [(UNKNOWN_KEY, "??", "Desconocida")], "airline_key long, airline_code string, airline_name string"
    )
    return known.unionByName(unknown)


def build_dim_airport(airports: DataFrame, weather_airports: DataFrame) -> DataFrame:
    with_weather = weather_airports.select("airport_code").distinct().withColumn("has_weather_data", F.lit(True))
    known = (
        airports.join(with_weather, "airport_code", "left")
        .select(
            surrogate_key("airport_code").alias("airport_key"),
            "airport_code", "airport_name", "city", "state", "country", "latitude", "longitude",
            F.coalesce("has_weather_data", F.lit(False)).alias("has_weather_data"),
        )
    )
    unknown = known.sparkSession.createDataFrame(
        [(UNKNOWN_KEY, "???", "Desconocido", None, None, None, None, None, False)],
        known.schema,
    )
    return known.unionByName(unknown)


def build_dim_weather(spark: SparkSession) -> DataFrame:
    """Dimensión 'junk' con todas las combinaciones de categorías + 'Sin dato'."""
    combos = list(itertools.product(*wc.CATEGORY_VALUES.values()))
    df = spark.createDataFrame(combos, ", ".join(f"{c} string" for c in CATEGORY_COLS))
    df = df.select(surrogate_key(*CATEGORY_COLS).alias("weather_key"), *CATEGORY_COLS, F.lit(True).alias("has_weather_data"))
    unknown = spark.createDataFrame(
        [(UNKNOWN_KEY, *([wc.NO_DATA] * len(CATEGORY_COLS)), False)], df.schema
    )
    return df.unionByName(unknown)


# ---------------------------------------------------------------------- hechos
def join_weather_at_departure(flights: DataFrame, weather: DataFrame) -> DataFrame:
    """Clima del origen en la hora local de la salida programada (registro HH:00)."""
    w = weather.select(
        F.col("airport_code").alias("origin_airport"),
        F.col("weather_date").alias("flight_date"),
        F.col("weather_hour").alias("scheduled_departure_hour"),
        *WEATHER_COLS,
    )
    return flights.join(w, ["origin_airport", "flight_date", "scheduled_departure_hour"], "left")


def build_fact_flights(
    flights: DataFrame,
    weather: DataFrame,
    dim_airline: DataFrame,
    dim_airport: DataFrame,
    thresholds: dict,
) -> DataFrame:
    df = wc.add_categories(join_weather_at_departure(flights, weather), thresholds)
    has_all_categories = F.lit(True)
    for c in CATEGORY_COLS:
        has_all_categories = has_all_categories & F.col(c).isNotNull()

    airline_keys = dim_airline.where(F.col("airline_key") != UNKNOWN_KEY).select("airline_code", "airline_key")
    airport_keys = dim_airport.where(F.col("airport_key") != UNKNOWN_KEY).select("airport_code", "airport_key")
    df = (
        df.join(airline_keys, "airline_code", "left")
        .join(
            airport_keys.withColumnRenamed("airport_code", "origin_airport").withColumnRenamed("airport_key", "origin_airport_key"),
            "origin_airport", "left",
        )
        .join(
            airport_keys.withColumnRenamed("airport_code", "destination_airport").withColumnRenamed("airport_key", "destination_airport_key"),
            "destination_airport", "left",
        )
    )
    return df.select(
        "flight_id",
        date_key("flight_date").alias("date_key"),
        F.coalesce("airline_key", F.lit(UNKNOWN_KEY)).alias("airline_key"),
        F.coalesce("origin_airport_key", F.lit(UNKNOWN_KEY)).alias("origin_airport_key"),
        F.coalesce("destination_airport_key", F.lit(UNKNOWN_KEY)).alias("destination_airport_key"),
        F.when(has_all_categories, surrogate_key(*CATEGORY_COLS)).otherwise(F.lit(UNKNOWN_KEY)).alias("weather_key"),
        "flight_number",
        "tail_number",
        "scheduled_departure_hhmm",
        "scheduled_departure_hour",
        "scheduled_arrival_hhmm",
        "distance",
        "scheduled_time",
        "elapsed_time",
        "air_time",
        "taxi_out",
        "taxi_in",
        "departure_delay",
        "arrival_delay",
        "air_system_delay",
        "security_delay",
        "airline_delay",
        "late_aircraft_delay",
        "weather_delay",
        "is_cancelled",
        "is_diverted",
        "cancellation_reason",
        F.when(F.col("is_cancelled"), None).otherwise(F.col("departure_delay") >= 15).alias("is_departure_delayed_15"),
        "is_arrival_delayed_15",
        F.lit(1).alias("flight_count"),
        *WEATHER_COLS,
    )


FACT_CHECKS = [
    Check("fk_date", "NOT _date_ok"),
    Check("fk_airline", "NOT _airline_ok"),
    Check("fk_origin_airport", "NOT _origin_ok"),
    Check("fk_destination_airport", "NOT _destination_ok"),
    Check("fk_weather", "NOT _weather_ok"),
    Check("unknown_airline", f"airline_key = {UNKNOWN_KEY}", severity="warn"),
    Check("unknown_origin_airport", f"origin_airport_key = {UNKNOWN_KEY}", severity="warn"),
    Check("no_weather_data", f"weather_key = {UNKNOWN_KEY}", severity="warn"),
]


def _with_fk_flags(fact: DataFrame, dims: dict[str, DataFrame]) -> DataFrame:
    def flag(df, dim, dim_key, fact_key, name):
        keys = dim.select(F.col(dim_key).alias(fact_key)).distinct().withColumn(name, F.lit(True))
        return df.join(keys, fact_key, "left").withColumn(name, F.coalesce(name, F.lit(False)))

    df = flag(fact, dims["date"], "date_key", "date_key", "_date_ok")
    df = flag(df, dims["airline"], "airline_key", "airline_key", "_airline_ok")
    df = flag(df, dims["airport"], "airport_key", "origin_airport_key", "_origin_ok")
    df = flag(df, dims["airport"], "airport_key", "destination_airport_key", "_destination_ok")
    return flag(df, dims["weather"], "weather_key", "weather_key", "_weather_ok")


def build_star(spark: SparkSession, cfg: PipelineConfig) -> None:
    t = cfg.table
    holidays = spark.table(t("silver", "holidays")) if spark.catalog.tableExists(t("silver", "holidays")) else None
    weather = spark.table(t("silver", "weather_hourly"))

    dim_date = build_dim_date(spark, cfg.start_iso, cfg.end_iso, holidays)
    merge_upsert(spark, dim_date, t("gold", "dim_date"), ["date_key"])
    overwrite_table(build_dim_airline(spark.table(t("silver", "airlines"))), t("gold", "dim_airline"))
    overwrite_table(build_dim_airport(spark.table(t("silver", "airports")), weather), t("gold", "dim_airport"))
    overwrite_table(build_dim_weather(spark), t("gold", "dim_weather"))

    dims = {
        "date": spark.table(t("gold", "dim_date")),
        "airline": spark.table(t("gold", "dim_airline")),
        "airport": spark.table(t("gold", "dim_airport")),
        "weather": spark.table(t("gold", "dim_weather")),
    }
    flights = spark.table(t("silver", "flights")).where(F.col("flight_date").between(cfg.start_iso, cfg.end_iso))
    weather_range = weather.where(F.col("weather_date").between(cfg.start_iso, cfg.end_iso))
    fact = build_fact_flights(
        flights, weather_range, dims["airline"], dims["airport"], cfg.section("weather_categories")
    )
    run_checks(spark, cfg, _with_fk_flags(fact, dims), "gold.fact_flights", FACT_CHECKS, unique_key=["flight_id"])
    lo, hi = (int(cfg.start_date.strftime("%Y%m%d")), int(cfg.end_date.strftime("%Y%m%d")))
    replace_range(spark, fact, t("gold", "fact_flights"), "date_key", lo, hi)

    document_star(spark, cfg)


def document_star(spark: SparkSession, cfg: PipelineConfig) -> None:
    t = cfg.table
    set_comments(spark, t("gold", "dim_date"), "Dimensión calendario. Clave date_key = yyyymmdd.", {
        "date_key": "PK, fecha como entero yyyymmdd",
        "day_of_week": "1 = lunes ... 7 = domingo",
        "is_holiday": "Feriado federal de EE.UU. (Nager.Date); null si no se cargó F3",
    })
    set_comments(spark, t("gold", "dim_airline"), "Dimensión aerolínea. airline_key = -1: desconocida.", {
        "airline_key": "PK, clave subrogada (xxhash64 del código IATA)",
    })
    set_comments(spark, t("gold", "dim_airport"),
        "Dimensión aeropuerto, usada con dos roles en fact_flights (origen y destino). airport_key = -1: desconocido.", {
        "airport_key": "PK, clave subrogada (xxhash64 del código IATA)",
        "has_weather_data": "True si el aeropuerto está entre los N con clima descargado",
    })
    set_comments(spark, t("gold", "dim_weather"),
        "Dimensión de condiciones climáticas en la salida (categorías). weather_key = -1: sin dato de clima.", {
        "precipitation_category": "mm en la hora previa: 0 sin; <2,5 leve; <7,6 moderada; resto fuerte",
        "wind_category": "km/h: <20 calmo; <40 moderado; resto fuerte",
        "temperature_category": "°C: <=0 bajo cero; <=10 frío; <=25 templado; resto cálido",
        "snow_category": "Nieve en la hora previa a la salida",
    })
    set_comments(spark, t("gold", "fact_flights"),
        "Hechos: un vuelo programado de 2015 (incluye cancelados y desviados). "
        "Clima: condiciones en el aeropuerto de origen a la hora local de la salida programada.", {
        "flight_id": "Clave del vuelo (dimensión degenerada)",
        "date_key": "FK a dim_date",
        "airline_key": "FK a dim_airline",
        "origin_airport_key": "FK a dim_airport (rol origen)",
        "destination_airport_key": "FK a dim_airport (rol destino)",
        "weather_key": "FK a dim_weather; -1 si el origen no tiene clima",
        "departure_delay": "Minutos de retraso de salida",
        "arrival_delay": "Minutos de retraso de llegada",
        "is_departure_delayed_15": "Salida con 15+ min de retraso; null si cancelado",
        "is_arrival_delayed_15": "Llegada con 15+ min de retraso; null si cancelado o desviado",
        "flight_count": "Siempre 1, para sumar vuelos",
    })
