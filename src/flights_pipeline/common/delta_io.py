"""Escrituras Delta re-ejecutables: ninguna repite filas si la tarea corre dos veces."""

from __future__ import annotations

from typing import Iterable, Mapping

from pyspark.sql import DataFrame, SparkSession


def table_exists(spark: SparkSession, table: str) -> bool:
    return spark.catalog.tableExists(table)


def overwrite_table(df: DataFrame, table: str) -> None:
    """Reemplazo total. Para tablas chicas de referencia y dimensiones."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )


def replace_range(
    spark: SparkSession,
    df: DataFrame,
    table: str,
    column: str,
    start: str | int,
    end: str | int,
) -> None:
    """Reemplaza solo las filas cuyo `column` cae en [start, end].

    Permite reprocesar un rango de fechas sin tocar el resto y sin duplicar.
    """
    lo, hi = (f"'{start}'", f"'{end}'") if isinstance(start, str) else (start, end)
    predicate = f"{column} >= {lo} AND {column} <= {hi}"
    df = df.where(predicate)
    if not table_exists(spark, table):
        df.write.format("delta").saveAsTable(table)
        return
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .saveAsTable(table)
    )


def merge_upsert(spark: SparkSession, df: DataFrame, table: str, keys: Iterable[str]) -> None:
    """Upsert por clave: actualiza si existe, inserta si no."""
    keys = list(keys)
    if not table_exists(spark, table):
        df.write.format("delta").saveAsTable(table)
        return
    from delta.tables import DeltaTable

    condition = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    (
        DeltaTable.forName(spark, table)
        .alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def _sql_string(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def set_comments(
    spark: SparkSession,
    table: str,
    table_comment: str,
    column_comments: Mapping[str, str] | None = None,
) -> None:
    """Documenta tabla y columnas en Unity Catalog."""
    spark.sql(f"COMMENT ON TABLE {table} IS {_sql_string(table_comment)}")
    existing = set(spark.table(table).columns)
    for column, comment in (column_comments or {}).items():
        if column in existing:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT {_sql_string(comment)}")
