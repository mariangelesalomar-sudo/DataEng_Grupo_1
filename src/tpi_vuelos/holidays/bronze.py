"""Bronze F3: la respuesta de Nager.Date tal cual, una fila por país y año.

- response_json es la lista completa de feriados del año, sin modificar: si cambia la lógica de
  silver, se reprocesa desde acá sin volver a llamar a la API.
- Re-ejecutable: MERGE por (country_code, year). Los años ya cargados no se vuelven a pedir,
  salvo con --force-reload.
- Lo que falla va a bronze.ingestion_errors (la misma tabla del clima y los vuelos).
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from .. import tables
from ..bronze.errors import ERROR_COLUMNS, append_errors  # noqa: F401 (se re-exporta)
from .nager import F3_SOURCE

KEY = ("country_code", "year")
RAW_COLUMNS = (
    "country_code", "year", "request_url", "response_json",
    "_source", "_source_file", "_batch_id", "_ingested_at",
)
RAW_SCHEMA = (
    "country_code string, year int, request_url string, response_json string, "
    "_source string, _source_file string, _batch_id string, _ingested_at timestamp"
)

RAW_TABLE_COMMENT = (
    "Bronze F3: feriados públicos de Nager.Date (https://date.nager.at, API v3), tal como los "
    "devuelve la API. Una fila por país y año; response_json es la lista completa sin modificar. "
    "Re-ejecutable: MERGE por (country_code, year)."
)
RAW_COLUMN_COMMENTS = {
    "country_code": "País pedido (ISO 3166-1 alfa-2), clave junto con year",
    "year": "Año pedido, clave junto con country_code",
    "request_url": "URL de la llamada",
    "response_json": "Respuesta de la API sin modificar: lista JSON con un objeto por feriado",
    "_source": "Fuente (F3-nager-date-public-holidays)",
    "_source_file": "URL de la llamada (linaje común a todas las fuentes)",
    "_batch_id": "Lote de carga: run_id del Job o manual-…",
    "_ingested_at": "Momento de la carga (UTC)",
}


# --- lógica pura --------------------------------------------------------------

def raw_record(
    country_code: str,
    year: int,
    payload: list[dict[str, Any]],
    *,
    url: str,
    batch_id: str,
    ingested_at: datetime,
    source: str = F3_SOURCE,
) -> tuple:
    """Una fila de bronze.holidays_raw, en el orden de RAW_COLUMNS."""
    if not batch_id:
        raise ValueError("batch_id no puede ser vacío")
    return (
        country_code.upper(), int(year), url, json.dumps(payload, ensure_ascii=False),
        source, url, batch_id, ingested_at,
    )


def error_record(
    country_code: str,
    year: int,
    error: BaseException,
    *,
    url: str,
    target_table: str,
    batch_id: str,
    ingested_at: datetime,
    source: str = F3_SOURCE,
) -> tuple:
    """Una fila de bronze.ingestion_errors, en el orden de ERROR_COLUMNS."""
    message = f"{type(error).__name__}: {error}"[:1000]
    payload = json.dumps({"country_code": country_code.upper(), "year": int(year), "url": url})
    return (source, target_table, "api_request_failed", message, payload, batch_id, ingested_at)


# --- Spark -------------------------------------------------------------------

def loaded_years(spark: Any, table: str, country_code: str) -> set[int]:
    """Años ya cargados en bronze para el país. Vacío si la tabla todavía no existe."""
    if not spark.catalog.tableExists(table):
        return set()
    rows = (
        spark.table(table).where(f"country_code = '{country_code.upper()}'")
        .select("year").distinct().collect()
    )
    return {int(r["year"]) for r in rows}


def merge_raw(spark: Any, rows: Sequence[tuple], table: str) -> None:
    """Inserta o reemplaza por (país, año): re-ejecutar nunca duplica filas."""
    if not rows:
        return
    df = spark.createDataFrame(list(rows), RAW_SCHEMA)
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
        tables.comment(spark, table, RAW_TABLE_COMMENT, RAW_COLUMN_COMMENTS)
        return
    view = "_holidays_raw_updates"
    df.createOrReplaceTempView(view)
    spark.sql(
        f"""
        MERGE INTO {table} AS t
        USING {view} AS s
        ON t.country_code = s.country_code AND t.year = s.year
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
