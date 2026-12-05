"""Ingesta bronze de F1 (CSV de Kaggle) tal como llega, más trazabilidad por fila.

- Todo se lee como string: bronze no limpia ni tipa, eso es trabajo de silver.
- Las filas que el lector de CSV no puede interpretar (cantidad de columnas distinta a la del
  encabezado) no se pierden: van a bronze.ingestion_errors con la línea original y el motivo.
- Re-ejecutable sin duplicar: cada archivo ocupa un único bloque de filas en su tabla y en la
  de errores, reemplazado con replaceWhere sobre _source_file (atómico en Delta).
- Cada carga deja una fila en bronze.load_log: qué archivo, a qué tabla, cuántas filas entraron
  y cuántas se rechazaron, en qué lote.

Las funciones de arriba son lógica pura (se testean sin Spark). ingest_csv importa pyspark de
forma perezosa: corre en Databricks o con Databricks Connect.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .lineage import lineage_values

F1_SOURCE = "F1-kaggle-2015-flights"
CORRUPT_COLUMN = "_corrupt_record"
INGESTION_ERRORS_TABLE = "ingestion_errors"
LOAD_LOG_TABLE = "load_log"

TABLE_COMMENTS = {
    "flights": "Bronze F1: flights.csv de Kaggle '2015 Flight Delays and Cancellations' (USDOT, CC0), "
    "tal como llega. Todas las columnas como texto. Una fila por vuelo programado.",
    "airlines": "Bronze F1: airlines.csv de Kaggle (IATA_CODE, AIRLINE), tal como llega.",
    "airports": "Bronze F1: airports.csv de Kaggle (IATA_CODE, AIRPORT, CITY, STATE, COUNTRY, "
    "LATITUDE, LONGITUDE), tal como llega.",
}

LINEAGE_COMMENTS = {
    "_source": "Fuente de origen (F1 = Kaggle 2015 Flight Delays and Cancellations)",
    "_source_file": "Ruta del archivo de origen en el volumen de Unity Catalog",
    "_batch_id": "Lote de carga: run_id del Job, o un id manual si se corrió a mano",
    "_ingested_at": "Momento de la carga (UTC)",
}


@dataclass(frozen=True)
class IngestResult:
    table: str
    source_file: str
    rows_loaded: int
    rows_rejected: int


# --- lógica pura -------------------------------------------------------------

def bronze_table(catalog: str, schema: str, file_name: str) -> str:
    """flights.csv -> <catalog>.<schema>.flights"""
    return f"{catalog}.{schema}.{file_name.rsplit('.', 1)[0]}"


def resolve_volume_path(template: str, catalog: str) -> str:
    """'/Volumes/{catalog}/bronze/flights_raw' -> ruta del volumen del catálogo de la corrida."""
    return template.format(catalog=catalog).rstrip("/")


def sql_string(text: str) -> str:
    """Literal de string SQL con comillas y barras escapadas."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def replace_predicate(source_file: str) -> str:
    """Predicado de replaceWhere: el bloque de filas que vino de este archivo."""
    return f"_source_file = {sql_string(source_file)}"


# --- Spark -------------------------------------------------------------------

def ingest_csv(
    spark: Any,
    *,
    catalog: str,
    schema: str,
    volume_path: str,
    file_name: str,
    batch_id: str,
    source: str = F1_SOURCE,
) -> IngestResult:
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    source_file = f"{volume_path.rstrip('/')}/{file_name}"
    table = bronze_table(catalog, schema, file_name)
    errors_table = f"{catalog}.{schema}.{INGESTION_ERRORS_TABLE}"
    predicate = replace_predicate(source_file)

    # El esquema sale del encabezado del archivo: todas las columnas como texto, más una
    # columna donde el lector deja la línea original si no la puede interpretar.
    header = spark.read.option("header", True).csv(source_file).columns
    read_schema = T.StructType(
        [T.StructField(c, T.StringType()) for c in header]
        + [T.StructField(CORRUPT_COLUMN, T.StringType())]
    )
    raw = (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
        .schema(read_schema)
        .csv(source_file)
    )
    lineage = lineage_values(source, source_file, batch_id, datetime.now(timezone.utc))
    for name, value in lineage.items():
        col = F.lit(value)
        raw = raw.withColumn(name, col.cast("timestamp") if name == "_ingested_at" else col)

    good = raw.where(F.col(CORRUPT_COLUMN).isNull()).drop(CORRUPT_COLUMN)
    rejected = raw.where(F.col(CORRUPT_COLUMN).isNotNull()).select(
        F.lit(table).alias("target_table"),
        F.lit("malformed_csv_row").alias("error_type"),
        F.lit("La cantidad de columnas no coincide con el encabezado").alias("error_message"),
        F.col(CORRUPT_COLUMN).alias("raw_record"),
        *lineage.keys(),
    )

    _replace_block(spark, good, table, predicate)
    _replace_block(spark, rejected, errors_table, predicate)

    rows_loaded = spark.table(table).where(predicate).count()
    rows_rejected = spark.table(errors_table).where(predicate).count()
    _log_load(spark, catalog, schema, batch_id, source, source_file, table, rows_loaded, rows_rejected)
    _comment_table(spark, table, TABLE_COMMENTS.get(table.rsplit(".", 1)[1]))
    return IngestResult(table, source_file, rows_loaded, rows_rejected)


def _replace_block(spark: Any, df: Any, table: str, predicate: str) -> None:
    """Reemplaza las filas que cumplen el predicado; crea la tabla si no existe."""
    writer = df.write.format("delta")
    if spark.catalog.tableExists(table):
        writer.mode("overwrite").option("replaceWhere", predicate).saveAsTable(table)
    else:
        writer.saveAsTable(table)  # modo por defecto: falla si la tabla ya existe


def _log_load(
    spark: Any,
    catalog: str,
    schema: str,
    batch_id: str,
    source: str,
    source_file: str,
    table: str,
    rows_loaded: int,
    rows_rejected: int,
) -> None:
    """El log es historial: se agrega una fila por carga, incluidas las re-ejecuciones."""
    from pyspark.sql import functions as F

    (
        spark.createDataFrame(
            [(batch_id, source, source_file, table, rows_loaded, rows_rejected)],
            "batch_id string, source string, source_file string, target_table string, "
            "rows_loaded long, rows_rejected long",
        )
        .withColumn("logged_at", F.current_timestamp())
        .write.format("delta")
        .mode("append")
        .saveAsTable(f"{catalog}.{schema}.{LOAD_LOG_TABLE}")
    )


def _comment_table(spark: Any, table: str, comment: str | None) -> None:
    """Documenta la tabla y las columnas de trazabilidad en Unity Catalog."""
    if comment:
        spark.sql(f"COMMENT ON TABLE {table} IS {sql_string(comment)}")
    for column, text in LINEAGE_COMMENTS.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT {sql_string(text)}")
