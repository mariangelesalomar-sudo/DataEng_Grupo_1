"""Bronze F2: respuestas de Open-Meteo tal como llegan, con trazabilidad de cada carga.

Diseño:
- Grano: una fila por aeropuerto y mes. Cada llamada a la API pide un mes para un grupo de
  aeropuertos (locations_per_request); la respuesta trae un bloque por aeropuerto, que se guarda
  sin tocar (response_json). Aplanar a una fila por hora es trabajo de silver.
- Incremental: antes de llamar se leen los (aeropuerto, mes) ya cargados y solo se piden los que
  faltan. Re-ejecutar no duplica filas ni gasta cuota; un repair run solo pide lo que falló.
  Con force_reload se vuelve a pedir todo el rango (y se reemplaza con MERGE, sin duplicar).
- Errores: una llamada que falla después de los reintentos no corta la corrida. Se registra en
  bronze.ingestion_errors (un registro por aeropuerto afectado, con el motivo) y, al final, la
  tarea termina en error para que el Job lo muestre y se pueda reparar.

Las funciones de arriba son lógica pura (se testean sin Spark ni red). Las de abajo importan
pyspark de forma perezosa: corren en Databricks o con Databricks Connect.
"""

from __future__ import annotations

import calendar
import json
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from .open_meteo import Airport, build_query_params, pair_with_airports, request_weight

F2_SOURCE = "F2-open-meteo-archive-era5"

RAW_COLUMNS = (
    "iata_code", "request_latitude", "request_longitude", "period_start", "period_end",
    "hourly_variables", "request_url", "response_json",
    "_source", "_source_file", "_batch_id", "_ingested_at",
)
RAW_SCHEMA = (
    "iata_code string, request_latitude double, request_longitude double, "
    "period_start date, period_end date, hourly_variables string, request_url string, "
    "response_json string, _source string, _source_file string, _batch_id string, "
    "_ingested_at timestamp"
)
ERROR_COLUMNS = (
    "source", "target_table", "error_type", "error_message", "payload", "_batch_id", "_ingested_at",
)
ERRORS_SCHEMA = (
    "source string, target_table string, error_type string, error_message string, "
    "payload string, _batch_id string, _ingested_at timestamp"
)

RAW_TABLE_COMMENT = (
    "Bronze F2: clima horario de Open-Meteo (reanálisis ERA5), tal como lo devuelve la API. "
    "Una fila por aeropuerto y mes; response_json es el bloque de ese aeropuerto sin modificar. "
    "Fuente: Zippenfenig, P. (2023), Open-Meteo.com Weather API; datos ERA5 de Copernicus C3S."
)
RAW_COLUMN_COMMENTS = {
    "iata_code": "Código IATA del aeropuerto para el que se pidió el clima",
    "request_latitude": "Latitud enviada a la API (de airports.csv). La API responde con la del punto de grilla más cercano",
    "request_longitude": "Longitud enviada a la API (de airports.csv)",
    "period_start": "Primer día pedido (inclusive)",
    "period_end": "Último día pedido (inclusive)",
    "hourly_variables": "Variables horarias pedidas, separadas por coma",
    "request_url": "URL completa de la llamada (la misma llamada puede incluir varios aeropuertos)",
    "response_json": "Bloque de la respuesta de la API para este aeropuerto, sin modificar",
    "_source": "Fuente de origen (F2 = Open-Meteo Historical Weather API)",
    "_source_file": "Origen del dato: la URL de la llamada",
    "_batch_id": "Lote de carga: run_id del Job, o un id manual si se corrió a mano",
    "_ingested_at": "Momento de la carga (UTC)",
}


@dataclass(frozen=True)
class WeatherRequest:
    """Una llamada a la API: un grupo de aeropuertos y un período."""

    airports: tuple[Airport, ...]
    start: date
    end: date
    variables: tuple[str, ...]

    @property
    def n_days(self) -> int:
        return (self.end - self.start).days + 1

    @property
    def weight(self) -> float:
        return request_weight(len(self.airports), self.n_days, len(self.variables))

    def params(self, timezone: str = "auto") -> dict[str, str]:
        return build_query_params(
            self.airports, self.start.isoformat(), self.end.isoformat(), self.variables, timezone
        )


# --- lógica pura -------------------------------------------------------------

def month_periods(start: date, end: date) -> list[tuple[date, date]]:
    """Corta [start, end] en meses calendario; el primero y el último pueden ser parciales."""
    if start > end:
        raise ValueError(f"start {start} es posterior a end {end}")
    periods = []
    current = start
    while current <= end:
        last_day = date(current.year, current.month, calendar.monthrange(current.year, current.month)[1])
        period_end = min(last_day, end)
        periods.append((current, period_end))
        current = date.fromordinal(period_end.toordinal() + 1)
    return periods


def chunked(items: Sequence[Any], size: int) -> Iterator[tuple[Any, ...]]:
    if size < 1:
        raise ValueError("size debe ser >= 1")
    for i in range(0, len(items), size):
        yield tuple(items[i : i + size])


def plan_requests(
    airports: Sequence[Airport],
    start: date,
    end: date,
    variables: Sequence[str],
    locations_per_request: int,
    already_loaded: Iterable[tuple[str, date, date]] = (),
) -> list[WeatherRequest]:
    """Llamadas por mes y por grupo de aeropuertos, salteando los (aeropuerto, mes) ya cargados."""
    loaded = set(already_loaded)
    plan: list[WeatherRequest] = []
    for p_start, p_end in month_periods(start, end):
        pending = [a for a in airports if (a.iata_code, p_start, p_end) not in loaded]
        for group in chunked(pending, locations_per_request):
            plan.append(WeatherRequest(group, p_start, p_end, tuple(variables)))
    return plan


def describe_plan(plan: Sequence[WeatherRequest], daily_limit: float = 10_000) -> str:
    weight = sum(r.weight for r in plan)
    n_airports = len({a.iata_code for r in plan for a in r.airports})
    return (
        f"{len(plan)} llamadas, {n_airports} aeropuertos, peso estimado {weight:.0f} "
        f"({weight / daily_limit:.1%} del límite diario de {daily_limit:,.0f})"
    )


def raw_records(
    request: WeatherRequest,
    payload: Any,
    *,
    url: str,
    batch_id: str,
    ingested_at: datetime,
    source: str = F2_SOURCE,
) -> list[tuple]:
    """Una fila por aeropuerto de la llamada, con su bloque de respuesta sin modificar."""
    pairs = pair_with_airports(payload, request.airports)
    rows = []
    for airport, item in pairs:
        if not isinstance(item, dict) or "hourly" not in item:
            raise ValueError(f"{airport.iata_code}: la respuesta no trae el bloque 'hourly'")
        rows.append((
            airport.iata_code, airport.latitude, airport.longitude, request.start, request.end,
            ",".join(request.variables), url, json.dumps(item, ensure_ascii=False),
            source, url, batch_id, ingested_at,
        ))
    return rows


def error_records(
    request: WeatherRequest,
    error: BaseException,
    *,
    url: str,
    target_table: str,
    batch_id: str,
    ingested_at: datetime,
    source: str = F2_SOURCE,
) -> list[tuple]:
    """Un registro por aeropuerto que se quedó sin datos, con el motivo."""
    message = f"{type(error).__name__}: {error}"[:1000]
    return [
        (
            source, target_table, "api_request_failed", message,
            json.dumps({
                "iata_code": a.iata_code,
                "period_start": request.start.isoformat(),
                "period_end": request.end.isoformat(),
                "url": url,
            }),
            batch_id, ingested_at,
        )
        for a in request.airports
    ]


# --- Spark -------------------------------------------------------------------

def read_weather_airports(spark: Any, table: str) -> list[Airport]:
    """Los aeropuertos elegidos (silver.weather_airports), en orden de ranking."""
    rows = spark.table(table).orderBy("rank").select("iata_code", "latitude", "longitude").collect()
    if not rows:
        raise ValueError(f"{table} está vacía: corré antes la tarea weather_airports")
    return [Airport(r["iata_code"], float(r["latitude"]), float(r["longitude"])) for r in rows]


def loaded_keys(spark: Any, table: str) -> set[tuple[str, date, date]]:
    """(aeropuerto, inicio, fin) ya cargados en bronze. Vacío si la tabla todavía no existe."""
    if not spark.catalog.tableExists(table):
        return set()
    rows = spark.table(table).select("iata_code", "period_start", "period_end").distinct().collect()
    return {(r["iata_code"], r["period_start"], r["period_end"]) for r in rows}


def merge_raw(spark: Any, rows: Sequence[tuple], table: str) -> None:
    """Inserta o reemplaza por (aeropuerto, período): re-ejecutar nunca duplica filas."""
    if not rows:
        return
    df = spark.createDataFrame(list(rows), RAW_SCHEMA)
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
        _comment_raw_table(spark, table)
        return
    view = "_weather_raw_updates"
    df.createOrReplaceTempView(view)
    spark.sql(
        f"""
        MERGE INTO {table} AS t
        USING {view} AS s
        ON t.iata_code = s.iata_code AND t.period_start = s.period_start AND t.period_end = s.period_end
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def append_errors(spark: Any, rows: Sequence[tuple], table: str) -> None:
    """El registro de errores es historial: se agrega, no se reemplaza."""
    if rows:
        spark.createDataFrame(list(rows), ERRORS_SCHEMA).write.format("delta").mode("append").saveAsTable(table)


def _sql_string(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _comment_raw_table(spark: Any, table: str) -> None:
    spark.sql(f"COMMENT ON TABLE {table} IS {_sql_string(RAW_TABLE_COMMENT)}")
    for column, text in RAW_COLUMN_COMMENTS.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT {_sql_string(text)}")
