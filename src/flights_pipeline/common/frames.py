"""Funciones de DataFrame reutilizables entre capas."""

from __future__ import annotations

from typing import Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F


def latest_per_key(df: DataFrame, keys: Sequence[str], order_col: str = "_ingested_at") -> DataFrame:
    """Deja una fila por clave: la de `order_col` más reciente."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("__rn", F.row_number().over(w)).where("__rn = 1").drop("__rn")


def try_cast(col: str, data_type: str) -> Column:
    """Cast que devuelve null si el valor no es convertible (no falla con ANSI activado)."""
    return F.expr(f"try_cast(`{col}` AS {data_type})")


def clean_code(col: str) -> Column:
    """Código en mayúsculas sin espacios; vacío -> null."""
    c = F.upper(F.trim(F.col(col)))
    return F.when(c == "", None).otherwise(c)


def clean_text(col: str) -> Column:
    c = F.trim(F.col(col))
    return F.when(c == "", None).otherwise(c)


def hhmm_hour(col: str) -> Column:
    """Hora (0-23) de un horario HHMM entero. 2400 se toma como 0."""
    return (F.floor(F.col(col) / 100) % 24).cast("int")


def hhmm_minute_of_day(col: str) -> Column:
    return ((F.floor(F.col(col) / 100) % 24) * 60 + F.col(col) % 100).cast("int")


def surrogate_key(*cols: Column | str) -> Column:
    """Clave subrogada determinística: la misma clave natural siempre da el mismo entero."""
    return F.xxhash64(*[F.col(c) if isinstance(c, str) else c for c in cols])


def date_key(col: str) -> Column:
    return F.date_format(F.col(col), "yyyyMMdd").cast("int")
