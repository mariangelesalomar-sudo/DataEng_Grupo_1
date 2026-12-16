"""Escritura de tablas Delta y comentarios de Unity Catalog, comunes a silver y gold.

- overwrite: reemplazo completo (tablas chicas: referencias y dimensiones).
- replace_where: reemplaza solo las filas de un predicado (re-ejecutable por rango sin duplicar).
  Si el código agregó columnas, primero las suma a la tabla en su lugar (Delta no acepta columnas
  nuevas al reemplazar por rango); las filas fuera del rango quedan con esas columnas en nulo.
- append: agrega filas (registros que guardan una entrada por corrida).
- Los comentarios se escriben al crear la tabla y en cada reemplazo completo, así un cambio de
  descripción en el código llega a Unity Catalog.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any


def sql_string(text: str) -> str:
    """Literal de texto SQL con comillas y barras escapadas."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def comment(spark: Any, table: str, table_comment: str, column_comments: Mapping[str, str]) -> None:
    spark.sql(f"COMMENT ON TABLE {table} IS {sql_string(table_comment)}")
    existing = set(spark.table(table).columns)
    for column, text in column_comments.items():
        if column in existing:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT {sql_string(text)}")


def overwrite(spark: Any, df: Any, table: str, table_comment: str, column_comments: Mapping[str, str]) -> None:
    """Reemplazo completo, incluido el esquema."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    comment(spark, table, table_comment, column_comments)


def add_columns_sql(table: str, df_columns: Sequence[tuple[str, str]], existing: Iterable[str]) -> list[str]:
    """ALTER TABLE para sumar las columnas del DataFrame que la tabla no tiene, cada una después de
    la que la precede en el DataFrame (df_columns: nombre y tipo, en orden)."""
    have = set(existing)
    statements = []
    for i, (name, data_type) in enumerate(df_columns):
        if name not in have:
            position = f"AFTER `{df_columns[i - 1][0]}`" if i else "FIRST"
            statements.append(f"ALTER TABLE {table} ADD COLUMNS (`{name}` {data_type} {position})")
            have.add(name)
    return statements


def replace_where(
    spark: Any, df: Any, table: str, predicate: str, table_comment: str, column_comments: Mapping[str, str]
) -> None:
    """Reemplaza solo las filas del predicado; si la tabla no existe, la crea y la comenta."""
    writer = df.write.format("delta")
    if spark.catalog.tableExists(table):
        df_columns = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
        for statement in add_columns_sql(table, df_columns, spark.table(table).columns):
            spark.sql(statement)
        writer.mode("overwrite").option("replaceWhere", predicate).saveAsTable(table)
    else:
        writer.saveAsTable(table)
        comment(spark, table, table_comment, column_comments)


def append(spark: Any, df: Any, table: str, table_comment: str, column_comments: Mapping[str, str]) -> None:
    """Agrega filas (registros por corrida); si la tabla no existe, la crea y la comenta."""
    existed = spark.catalog.tableExists(table)
    df.write.format("delta").mode("append").saveAsTable(table)
    if not existed:
        comment(spark, table, table_comment, column_comments)
