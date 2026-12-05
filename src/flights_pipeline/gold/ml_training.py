"""Gold B: ml_flight_delay_training. Una fila por vuelo completado con clima en el origen.

Regla anti-fuga: toda predictora se conoce antes de la salida programada. Las
variables históricas usan solo días ANTERIORES a la fecha del vuelo
(ventana [fecha - N días, fecha - 1 día]); nunca el mismo día ni el futuro.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from flights_pipeline.common.delta_io import overwrite_table, replace_range, set_comments
from flights_pipeline.config import PipelineConfig
from flights_pipeline.gold.ml_dictionary import DICTIONARY, dictionary_rows
from flights_pipeline.gold.star_schema import WEATHER_COLS, join_weather_at_departure

TABLE = "ml_flight_delay_training"
HISTORY_ENTITIES = {
    "airline": ["airline_code"],
    "origin": ["origin_airport"],
    "route": ["origin_airport", "destination_airport"],
}


def history_features(flights: DataFrame, keys: Sequence[str], prefix: str, window_days: int) -> DataFrame:
    """Tasa de llegadas demoradas y cantidad de vuelos completados de la entidad
    en los `window_days` días previos a cada fecha (excluye el mismo día).

    Devuelve una fila por (keys, flight_date) para cada día en que la entidad voló.
    """
    # count(col) cuenta solo no nulos = vuelos completados (cancelados/desviados son null).
    daily = flights.groupBy(*keys, "flight_date").agg(
        F.count("is_arrival_delayed_15").alias("_n"),
        F.sum(F.col("is_arrival_delayed_15").cast("int")).alias("_late"),
    )
    w = (
        Window.partitionBy(*keys)
        .orderBy(F.datediff("flight_date", F.lit("1970-01-01")))
        .rangeBetween(-window_days, -1)
    )
    n = F.coalesce(F.sum("_n").over(w), F.lit(0))
    late = F.coalesce(F.sum("_late").over(w), F.lit(0))
    return daily.select(
        *keys,
        "flight_date",
        n.alias(f"{prefix}_flights_{window_days}d"),
        F.when(n > 0, late / n).alias(f"{prefix}_delay_rate_{window_days}d"),
    )


def days_to_nearest_holiday(dates: DataFrame, holidays: DataFrame | None) -> DataFrame:
    if holidays is None:
        return dates.withColumn("days_to_nearest_holiday", F.lit(None).cast("int")).withColumn(
            "is_holiday", F.lit(None).cast("boolean")
        )
    fed = holidays.where("is_federal").select("holiday_date")
    return (
        dates.crossJoin(fed)
        .groupBy("flight_date")
        .agg(F.min(F.abs(F.datediff("holiday_date", "flight_date"))).alias("days_to_nearest_holiday"))
        .withColumn("is_holiday", F.col("days_to_nearest_holiday") == 0)
        .join(dates, "flight_date", "right")
    )


def assign_split(df: DataFrame, validation_start: str, test_start: str) -> DataFrame:
    return df.withColumn(
        "split",
        F.when(F.col("flight_date") < F.lit(validation_start), "train")
        .when(F.col("flight_date") < F.lit(test_start), "validation")
        .otherwise("test"),
    )


def build_training_frame(
    flights_in_range: DataFrame,
    flights_with_lookback: DataFrame,
    weather: DataFrame,
    holidays: DataFrame | None,
    window_days: int,
    validation_start: str,
    test_start: str,
) -> tuple[DataFrame, DataFrame]:
    """Devuelve (tabla de entrenamiento, vuelos excluidos con motivo)."""
    with_weather = join_weather_at_departure(flights_in_range, weather)
    reason = (
        F.when(F.col("is_cancelled"), "cancelled")
        .when(F.col("is_diverted"), "diverted")
        .when(F.col("arrival_delay").isNull(), "missing_arrival_delay")
        .when(F.col("temperature_2m").isNull() & F.col("precipitation").isNull(), "no_weather_at_origin")
    )
    labeled = with_weather.withColumn("_exclusion_reason", reason)
    excluded = labeled.where(F.col("_exclusion_reason").isNotNull()).select("flight_id", "flight_date", "_exclusion_reason")
    base = labeled.where(F.col("_exclusion_reason").isNull())

    for prefix, keys in HISTORY_ENTITIES.items():
        base = base.join(history_features(flights_with_lookback, keys, prefix, window_days), [*keys, "flight_date"], "left")

    dates = base.select("flight_date").distinct()
    base = base.join(F.broadcast(days_to_nearest_holiday(dates, holidays)), "flight_date", "left")

    hist_cols = [f"{p}_{m}_{window_days}d" for p in HISTORY_ENTITIES for m in ("delay_rate", "flights")]
    out = base.select(
        "flight_id",
        "flight_date",
        F.month("flight_date").alias("month"),
        F.dayofmonth("flight_date").alias("day_of_month"),
        "day_of_week",
        (F.col("day_of_week") >= 6).alias("is_weekend"),
        "is_holiday",
        "days_to_nearest_holiday",
        "scheduled_departure_hour",
        "scheduled_arrival_hour",
        F.col("airline_code").alias("airline"),
        "origin_airport",
        "destination_airport",
        "distance",
        "scheduled_time",
        *WEATHER_COLS,
        *hist_cols,
        F.col("is_arrival_delayed_15").cast("int").alias("label_arrival_delayed_15"),
    )
    return assign_split(out, validation_start, test_start), excluded


def build_ml_table(spark: SparkSession, cfg: PipelineConfig) -> None:
    t = cfg.table
    ml = cfg.section("ml")
    window = ml["history_window_days"]
    silver_flights = spark.table(t("silver", "flights"))
    in_range = silver_flights.where(F.col("flight_date").between(cfg.start_iso, cfg.end_iso))
    lookback_start = (cfg.start_date - timedelta(days=window)).isoformat()
    with_lookback = silver_flights.where(F.col("flight_date").between(lookback_start, cfg.end_iso))
    weather = spark.table(t("silver", "weather_hourly")).where(F.col("weather_date").between(cfg.start_iso, cfg.end_iso))
    holidays = spark.table(t("silver", "holidays")) if spark.catalog.tableExists(t("silver", "holidays")) else None

    training, excluded = build_training_frame(
        in_range, with_lookback, weather, holidays, window, ml["validation_start"], ml["test_start"]
    )
    target = t("gold", TABLE)
    replace_range(spark, training, target, "flight_date", cfg.start_iso, cfg.end_iso)

    _log_population(spark, cfg, in_range, excluded, spark.table(target))
    _document(spark, cfg, target)


def _log_population(spark, cfg, in_range, excluded, training_table) -> None:
    rows = [("silver_flights_in_range", in_range.count(), "Vuelos válidos en Silver dentro del rango")]
    quarantine = cfg.table("silver", "flights_quarantine")
    if spark.catalog.tableExists(quarantine):
        q = spark.table(quarantine).where(F.col("flight_date").between(cfg.start_iso, cfg.end_iso))
        for r in q.groupBy("_quarantine_reason").count().collect():
            rows.append((f"excluded_in_silver:{r['_quarantine_reason']}", r["count"], "Filas en cuarentena (no llegan a Silver)"))
    for r in excluded.groupBy("_exclusion_reason").count().collect():
        rows.append((f"excluded:{r['_exclusion_reason']}", r["count"], "Fuera de la población del problema"))
    in_table = training_table.where(F.col("flight_date").between(cfg.start_iso, cfg.end_iso))
    for r in in_table.groupBy("split").agg(F.count(F.lit(1)).alias("n"), F.avg("label_arrival_delayed_15").alias("pos")).collect():
        rows.append((f"included:{r['split']}", r["n"], f"Tasa de positivos {r['pos']:.3f}"))

    df = spark.createDataFrame(rows, "step string, rows long, detail string").select(
        F.lit(cfg.run_id).alias("run_id"), F.lit(cfg.start_iso).alias("range_start"), F.lit(cfg.end_iso).alias("range_end"),
        "step", "rows", "detail", F.current_timestamp().alias("logged_at"),
    )
    df.write.mode("append").saveAsTable(cfg.table("gold", "ml_population_log"))
    for row in rows:
        print(f"[ML] {row[0]:<45} {row[1]:>10,}  {row[2]}")


def _document(spark, cfg, target) -> None:
    set_comments(
        spark, target,
        "Gold B: dataset de entrenamiento para predecir llegada con 15+ min de retraso. "
        "Población: vuelos completados (ni cancelados ni desviados) con clima en el origen. "
        "Supuesto: pronóstico perfecto del clima en la hora de salida (datos de reanálisis ERA5). "
        "Partición temporal en la columna split.",
        {d["column"]: f"{d['description']} | Origen: {d['origin']} | Disponible: {d['availability']}" for d in DICTIONARY},
    )
    dictionary = spark.createDataFrame(dictionary_rows(), "column string, data_type string, description string, origin string, availability string, role string")
    overwrite_table(dictionary, cfg.table("gold", f"{TABLE}_dictionary"))
    set_comments(spark, cfg.table("gold", f"{TABLE}_dictionary"), f"Diccionario de datos de {TABLE}.")
