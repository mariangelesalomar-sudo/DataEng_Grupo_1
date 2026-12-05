"""Registros de auditoría: errores de ingesta y log de cargas."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from flights_pipeline.config import PipelineConfig

INGESTION_ERRORS_TABLE = "ingestion_errors"
LOAD_LOG_TABLE = "load_log"

INGESTION_ERRORS_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("entity", T.StringType()),
        T.StructField("error_type", T.StringType()),
        T.StructField("error_message", T.StringType()),
        T.StructField("payload", T.StringType()),
        T.StructField("logged_at", T.TimestampType()),
    ]
)

LOAD_LOG_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("entity", T.StringType()),
        T.StructField("target_table", T.StringType()),
        T.StructField("rows_written", T.LongType()),
        T.StructField("detail", T.StringType()),
        T.StructField("logged_at", T.TimestampType()),
    ]
)


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def log_ingestion_errors(
    spark: SparkSession,
    cfg: PipelineConfig,
    source: str,
    entity: str,
    errors: Iterable[tuple[str, str, str | None]],
) -> int:
    """Registra (error_type, error_message, payload) en bronze.ingestion_errors."""
    rows = [(cfg.run_id, source, entity, et, msg, payload, _now()) for et, msg, payload in errors]
    if rows:
        spark.createDataFrame(rows, INGESTION_ERRORS_SCHEMA).write.mode("append").saveAsTable(
            cfg.table("bronze", INGESTION_ERRORS_TABLE)
        )
    return len(rows)


def log_load(
    spark: SparkSession,
    cfg: PipelineConfig,
    source: str,
    entity: str,
    target_table: str,
    rows_written: int,
    detail: str = "",
) -> None:
    row = [(cfg.run_id, source, entity, target_table, int(rows_written), detail, _now())]
    spark.createDataFrame(row, LOAD_LOG_SCHEMA).write.mode("append").saveAsTable(
        cfg.table("bronze", LOAD_LOG_TABLE)
    )
