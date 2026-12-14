"""Registro de errores de ingesta (bronze.ingestion_errors), común a todas las fuentes.

Una fila por cosa que no se pudo ingestar, con el motivo. Es historial: se agrega, nunca se
reemplaza. Lo usan el clima (F2: una llamada a la API que falló) y los vuelos (F1: un archivo
que falta o una fila mal formada).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

ERROR_COLUMNS = (
    "source", "target_table", "error_type", "error_message", "payload", "_batch_id", "_ingested_at",
)
ERRORS_SCHEMA = (
    "source string, target_table string, error_type string, error_message string, "
    "payload string, _batch_id string, _ingested_at timestamp"
)


def append_errors(spark: Any, rows: Sequence[tuple], table: str) -> None:
    """Agrega registros armados en Python (tuplas en el orden de ERROR_COLUMNS)."""
    if rows:
        append_errors_df(spark.createDataFrame(list(rows), ERRORS_SCHEMA), table)


def append_errors_df(df: Any, table: str) -> None:
    """Agrega un DataFrame que ya tiene las columnas de ERROR_COLUMNS (p. ej. filas mal formadas)."""
    df.select(*ERROR_COLUMNS).write.format("delta").mode("append").saveAsTable(table)
