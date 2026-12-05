"""F2 -> Bronze: clima horario de Open-Meteo para los N aeropuertos de origen con más vuelos.

- La respuesta cruda de cada llamada se guarda como archivo JSON en el volumen de landing.
- bronze.weather_raw tiene una fila por (aeropuerto, mes) con el JSON de esa ubicación.
- Re-ejecutar no repite llamadas: los (aeropuerto, mes) ya cargados se omiten
  (salvo force_reload=true), y la escritura es MERGE por esa clave.
- Antes de llamar se estima el peso; si supera el presupuesto de la corrida, se detiene.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from flights_pipeline.common.audit import log_ingestion_errors, log_load
from flights_pipeline.common.delta_io import merge_upsert, set_comments
from flights_pipeline.config import PipelineConfig
from flights_pipeline.sources import open_meteo as om
from flights_pipeline.sources.http import HttpError, get_with_retry

SOURCE = "open_meteo_archive"
TABLE = "weather_raw"
KEY = ("airport_code", "period_start", "period_end")

RAW_SCHEMA = T.StructType(
    [
        T.StructField("airport_code", T.StringType()),
        T.StructField("requested_latitude", T.DoubleType()),
        T.StructField("requested_longitude", T.DoubleType()),
        T.StructField("period_start", T.DateType()),
        T.StructField("period_end", T.DateType()),
        T.StructField("hourly_variables", T.StringType()),
        T.StructField("request_url", T.StringType()),
        T.StructField("response_json", T.StringType()),
        T.StructField("_source_file", T.StringType()),
        T.StructField("_ingested_at", T.TimestampType()),
        T.StructField("_batch_id", T.StringType()),
    ]
)


class WeatherBudgetExceeded(RuntimeError):
    pass


def select_top_airports(spark: SparkSession, cfg: PipelineConfig) -> list[om.Airport]:
    """Los N orígenes con más vuelos en el rango, con coordenadas válidas."""
    flights = spark.table(cfg.table("silver", "flights")).where(
        F.col("flight_date").between(cfg.start_iso, cfg.end_iso)
    )
    top = (
        flights.groupBy(F.col("origin_airport").alias("code"))
        .count()
        .orderBy(F.desc("count"), F.asc("code"))
        .limit(cfg.top_n_airports)
    )
    airports = spark.table(cfg.table("silver", "airports")).select(
        F.col("airport_code").alias("code"), "latitude", "longitude"
    )
    rows = top.join(airports, "code", "left").orderBy(F.desc("count"), F.asc("code")).collect()
    missing = [r["code"] for r in rows if r["latitude"] is None or r["longitude"] is None]
    if missing:
        log_ingestion_errors(
            spark, cfg, SOURCE, "airports",
            [("missing_coordinates", f"Aeropuerto top sin coordenadas: {c}", c) for c in missing],
        )
    return [om.Airport(r["code"], float(r["latitude"]), float(r["longitude"])) for r in rows if r["code"] not in missing]


def _already_loaded(spark: SparkSession, cfg: PipelineConfig) -> set:
    table = cfg.table("bronze", TABLE)
    if cfg.force_reload or not spark.catalog.tableExists(table):
        return set()
    return {
        (r["airport_code"], r["period_start"], r["period_end"])
        for r in spark.table(table).select(*KEY).distinct().collect()
    }


def ingest_weather(spark: SparkSession, cfg: PipelineConfig, session=None) -> dict:
    import requests

    settings = cfg.section("open_meteo")
    variables = settings["hourly_variables"]
    airports = select_top_airports(spark, cfg)
    plan = om.plan_requests(
        airports, cfg.start_date, cfg.end_date, variables,
        settings["locations_per_request"], _already_loaded(spark, cfg),
    )
    print(f"[weather] Plan: {om.describe_plan(plan)}")
    weight = om.total_weight(plan)
    if weight > settings["max_weight_per_run"]:
        raise WeatherBudgetExceeded(
            f"Peso estimado {weight:.0f} supera max_weight_per_run={settings['max_weight_per_run']}. "
            "Achicar el rango de fechas o top_n_airports."
        )

    session = session or requests.Session()
    limiter = om.WeightRateLimiter(settings["max_weight_per_minute"])
    target = cfg.table("bronze", TABLE)
    buffer: list[tuple] = []
    errors: list[tuple[str, str, str | None]] = []
    written = 0

    def flush() -> None:
        nonlocal written
        if buffer:
            merge_upsert(spark, spark.createDataFrame(buffer, RAW_SCHEMA), target, KEY)
            written += len(buffer)
            buffer.clear()

    for i, req in enumerate(plan):
        limiter.acquire(req.weight)
        params = req.params()
        try:
            response = get_with_retry(
                session, settings["url"], params,
                max_retries=settings["max_retries"],
                backoff_seconds=settings["backoff_seconds"],
                timeout_seconds=settings["timeout_seconds"],
            )
            payload = response.json()
            pairs = om.split_response(payload, req.airports)
        except (HttpError, ValueError) as exc:
            errors.append(("api_error", str(exc)[:2000], json.dumps(params)))
            continue

        raw_path = cfg.landing_path(
            "weather_dir", f"period={req.start_date:%Y-%m}", f"run_id={cfg.run_id}", f"request_{i:04d}.json"
        )
        os.makedirs(os.path.dirname(raw_path), exist_ok=True)
        with open(raw_path, "w", encoding="utf-8") as fh:
            fh.write(response.text)

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        for airport, item in pairs:
            buffer.append((
                airport.code, airport.latitude, airport.longitude, req.start_date, req.end_date,
                ",".join(variables), response.url, json.dumps(item), raw_path, now, cfg.run_id,
            ))
        if len(buffer) >= 100:
            flush()
    flush()

    log_ingestion_errors(spark, cfg, SOURCE, "weather_hourly", errors)
    log_load(spark, cfg, SOURCE, "weather_hourly", target, written,
             f"requests={len(plan)}, failed={len(errors)}, weight={weight:.1f}")
    if spark.catalog.tableExists(target):
        set_comments(
            spark, target,
            "Bronze: respuesta JSON de Open-Meteo Historical Weather API (reanálisis ERA5, Copernicus C3S) "
            "por aeropuerto y mes, sin transformar. Cita: Zippenfenig, P. (2023), Open-Meteo.com Weather API.",
            {
                "airport_code": "Código IATA del aeropuerto consultado",
                "requested_latitude": "Latitud enviada a la API (airports.csv)",
                "requested_longitude": "Longitud enviada a la API (airports.csv)",
                "period_start": "Primer día del período pedido",
                "period_end": "Último día del período pedido",
                "response_json": "Objeto JSON de la API para esta ubicación",
                "_source_file": "Archivo con la respuesta HTTP completa en el volumen de landing",
            },
        )

    failed_fraction = len(errors) / len(plan) if plan else 0.0
    if failed_fraction > settings["max_failed_fraction"]:
        raise RuntimeError(
            f"{len(errors)} de {len(plan)} llamadas fallaron (ver bronze.ingestion_errors). "
            "Re-ejecutar: solo se piden los períodos faltantes."
        )
    return {"requests": len(plan), "rows_written": written, "failed": len(errors), "weight": weight}
