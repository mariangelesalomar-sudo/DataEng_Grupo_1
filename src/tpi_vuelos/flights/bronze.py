"""Bronze F1: los CSV de Kaggle (vuelos 2015) tal como vienen, con trazabilidad de cada carga.

Reemplaza al notebook Notebooks/Exploracion_bronze.ipynb (borrado; queda en el historial de Git)
y genera las mismas tablas con las mismas columnas:
- bronze.airlines, bronze.airports y bronze.flights: las columnas del CSV, todas como texto (sin
  inferir tipos), más el linaje (_source, _source_file, _batch_id, _ingested_at).

Diseño:
- Re-ejecutable: cada tabla se reemplaza completa (los archivos son estáticos, sin rango de fechas).
  Correrla dos veces da el mismo resultado.
- Errores, en bronze.ingestion_errors (un registro por problema, con el motivo):
  - De archivo: no se puede leer o el encabezado no tiene las columnas esperadas. Ese archivo no
    se carga y su tabla queda como estaba.
  - De fila: filas mal formadas (otra cantidad de campos), detectadas con el modo PERMISSIVE de
    Spark. Si son max_bad_rows o menos, se registran y se carga el resto. Si son más, el archivo
    no se carga (no se reemplaza una tabla buena por una incompleta).
  Si algún archivo no se cargó, la tarea termina en error para que el Job lo muestre y se pueda
  hacer una repair run.

Las funciones de arriba son lógica pura (se testean sin Spark). Las de abajo importan pyspark de
forma perezosa: corren en Databricks o con Databricks Connect.
"""

from __future__ import annotations

import csv
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from ..bronze.errors import append_errors, append_errors_df

F1_SOURCE = "F1-kaggle-2015-flights"
CORRUPT_COLUMN = "_corrupt_record"

# Encabezado de cada archivo, en el orden en que viene en Kaggle. Es el contrato con silver.
FLIGHTS_COLUMNS = (
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER",
    "ORIGIN_AIRPORT", "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE", "DEPARTURE_TIME",
    "DEPARTURE_DELAY", "TAXI_OUT", "WHEELS_OFF", "SCHEDULED_TIME", "ELAPSED_TIME", "AIR_TIME",
    "DISTANCE", "WHEELS_ON", "TAXI_IN", "SCHEDULED_ARRIVAL", "ARRIVAL_TIME", "ARRIVAL_DELAY",
    "DIVERTED", "CANCELLED", "CANCELLATION_REASON", "AIR_SYSTEM_DELAY", "SECURITY_DELAY",
    "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
)
AIRLINES_COLUMNS = ("IATA_CODE", "AIRLINE")
AIRPORTS_COLUMNS = ("IATA_CODE", "AIRPORT", "CITY", "STATE", "COUNTRY", "LATITUDE", "LONGITUDE")

KAGGLE_CITATION = (
    "Fuente: U.S. DOT Bureau of Transportation Statistics, publicado en Kaggle como "
    "'2015 Flight Delays and Cancellations' (https://www.kaggle.com/datasets/usdot/flight-delays)."
)

LINEAGE_COMMENTS = {
    "_source": "Fuente de origen (F1 = vuelos de Kaggle 2015)",
    "_source_file": "Ruta del archivo CSV en el volumen",
    "_batch_id": "Lote de carga: run_id del Job, o un id manual si se corrió a mano",
    "_ingested_at": "Momento de la carga (UTC)",
}

TABLE_COMMENTS = {
    "flights": "Bronze F1: flights.csv tal cual (todo texto), un vuelo programado por fila. ",
    "airlines": "Bronze F1: airlines.csv tal cual (todo texto), una aerolínea por fila. ",
    "airports": "Bronze F1: airports.csv tal cual (todo texto), un aeropuerto por fila. ",
}

COLUMN_COMMENTS = {
    "flights": {
        "YEAR": "Año del vuelo",
        "MONTH": "Mes del vuelo (1 a 12)",
        "DAY": "Día del mes",
        "DAY_OF_WEEK": "Día de la semana (1 = lunes ... 7 = domingo)",
        "AIRLINE": "Código IATA de la aerolínea",
        "FLIGHT_NUMBER": "Número de vuelo",
        "TAIL_NUMBER": "Matrícula del avión",
        "ORIGIN_AIRPORT": "Aeropuerto de origen (IATA; en octubre, código numérico del BTS)",
        "DESTINATION_AIRPORT": "Aeropuerto de destino (IATA; en octubre, código numérico del BTS)",
        "SCHEDULED_DEPARTURE": "Salida programada, HHMM en hora local",
        "DEPARTURE_TIME": "Salida real, HHMM en hora local",
        "DEPARTURE_DELAY": "Demora de salida en minutos",
        "TAXI_OUT": "Minutos entre la puerta y el despegue",
        "WHEELS_OFF": "Hora de despegue, HHMM local",
        "SCHEDULED_TIME": "Duración programada en minutos",
        "ELAPSED_TIME": "Duración real en minutos",
        "AIR_TIME": "Minutos en el aire",
        "DISTANCE": "Distancia entre aeropuertos en millas",
        "WHEELS_ON": "Hora de aterrizaje, HHMM local",
        "TAXI_IN": "Minutos entre el aterrizaje y la puerta",
        "SCHEDULED_ARRIVAL": "Llegada programada, HHMM en hora local",
        "ARRIVAL_TIME": "Llegada real, HHMM en hora local",
        "ARRIVAL_DELAY": "Demora de llegada en minutos",
        "DIVERTED": "1 si el vuelo fue desviado",
        "CANCELLED": "1 si el vuelo fue cancelado",
        "CANCELLATION_REASON": "Motivo de cancelación (A aerolínea, B clima, C sistema aéreo, D seguridad)",
        "AIR_SYSTEM_DELAY": "Minutos de demora atribuidos al sistema aéreo",
        "SECURITY_DELAY": "Minutos de demora atribuidos a seguridad",
        "AIRLINE_DELAY": "Minutos de demora atribuidos a la aerolínea",
        "LATE_AIRCRAFT_DELAY": "Minutos de demora por llegada tarde del avión",
        "WEATHER_DELAY": "Minutos de demora atribuidos al clima",
    },
    "airlines": {
        "IATA_CODE": "Código IATA de la aerolínea",
        "AIRLINE": "Nombre de la aerolínea",
    },
    "airports": {
        "IATA_CODE": "Código IATA del aeropuerto",
        "AIRPORT": "Nombre del aeropuerto",
        "CITY": "Ciudad",
        "STATE": "Estado (EE.UU.)",
        "COUNTRY": "País",
        "LATITUDE": "Latitud (grados decimales); vacía en ECP, PBG y UST",
        "LONGITUDE": "Longitud (grados decimales); vacía en ECP, PBG y UST",
    },
}


@dataclass(frozen=True)
class SourceFile:
    """Un CSV del volumen y la tabla bronze a la que va."""

    kind: str                       # "flights", "airlines" o "airports"
    file_name: str                  # p. ej. "flights.csv"
    path: str                       # ruta completa en el volumen
    table: str                      # nombre completo catálogo.esquema.tabla
    columns: tuple[str, ...]        # encabezado esperado


@dataclass
class FileResult:
    """Lo que pasó con un archivo en esta corrida."""

    file: SourceFile
    loaded: bool = False
    rows: int = 0
    bad_rows: int = 0
    error: str = ""


# --- lógica pura -------------------------------------------------------------

def volume_path(catalog: str, schema: str, volume: str) -> str:
    return f"/Volumes/{catalog}/{schema}/{volume}"


def source_files(cfg: Mapping[str, Any]) -> list[SourceFile]:
    """Los 3 archivos de F1 en el orden de carga (primero las referencias, después los vuelos)."""
    env, f = cfg["environment"], cfg["flights"]
    base = volume_path(env["catalog"], env["bronze_schema"], f["raw_volume"])
    schema = f"{env['catalog']}.{env['bronze_schema']}"
    specs = (
        ("airlines", f["airlines_file"], f["bronze_airlines_table"], AIRLINES_COLUMNS),
        ("airports", f["airports_file"], f["bronze_airports_table"], AIRPORTS_COLUMNS),
        ("flights", f["flights_file"], f["bronze_table"], FLIGHTS_COLUMNS),
    )
    return [
        SourceFile(kind, file_name, f"{base}/{file_name}", f"{schema}.{table}", columns)
        for kind, file_name, table, columns in specs
    ]


def parse_header(line: str) -> list[str]:
    """Nombres de columna de la primera línea de un CSV (sin BOM ni espacios)."""
    if not line or not line.strip():
        return []
    first = next(csv.reader([line.lstrip("﻿")]))
    return [name.strip() for name in first]


def header_problem(header: Sequence[str], expected: Sequence[str]) -> str:
    """Motivo por el que el encabezado no sirve, o "" si coincide exactamente con el esperado.

    Se exige el mismo orden, porque el CSV se lee con un esquema fijo (todo texto) por posición.
    """
    header, expected = list(header), list(expected)
    if header == expected:
        return ""
    if not header:
        return "el archivo está vacío o no tiene encabezado"
    missing = [c for c in expected if c not in header]
    extra = [c for c in header if c not in expected]
    parts = []
    if missing:
        parts.append(f"faltan columnas: {', '.join(missing)}")
    if extra:
        parts.append(f"sobran columnas: {', '.join(extra)}")
    if not parts:
        parts.append("las columnas están en otro orden")
    return "; ".join(parts)


def csv_schema(columns: Sequence[str]) -> str:
    """Esquema DDL: todas las columnas como texto, más la columna de filas mal formadas."""
    return ", ".join(f"`{c}` string" for c in (*columns, CORRUPT_COLUMN))


def exceeds_bad_rows(bad_rows: int, max_bad_rows: int) -> bool:
    if max_bad_rows < 0:
        raise ValueError("max_bad_rows no puede ser negativo")
    return bad_rows > max_bad_rows


def file_error_record(
    file: SourceFile,
    error_type: str,
    message: str,
    *,
    batch_id: str,
    ingested_at: datetime,
    source: str = F1_SOURCE,
) -> tuple:
    """Un registro de bronze.ingestion_errors para un problema de archivo entero."""
    return (
        source, file.table, error_type, message[:1000],
        json.dumps({"file": file.path}), batch_id, ingested_at,
    )


def table_comment(kind: str) -> str:
    return TABLE_COMMENTS[kind] + KAGGLE_CITATION


def describe_results(results: Sequence[FileResult]) -> list[str]:
    lines = []
    for r in results:
        if r.loaded:
            extra = f" ({r.bad_rows:,} filas mal formadas registradas)" if r.bad_rows else ""
            lines.append(f"  OK    {r.file.file_name} -> {r.file.table}: {r.rows:,} filas{extra}")
        else:
            lines.append(f"  ERROR {r.file.file_name} -> {r.file.table}: {r.error}")
    return lines


# --- Spark -------------------------------------------------------------------

def read_header(spark: Any, path: str) -> list[str]:
    """Lee solo la primera línea del archivo."""
    rows = spark.read.text(path).limit(1).collect()
    return parse_header(rows[0][0] if rows else "")


def read_csv(spark: Any, file: SourceFile) -> Any:
    """El CSV con todas las columnas como texto. Las filas mal formadas traen _corrupt_record."""
    return (
        spark.read
        .schema(csv_schema(file.columns))
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
        .csv(file.path)
    )


def bad_rows_df(
    df: Any, file: SourceFile, *, batch_id: str, ingested_at: datetime, source: str = F1_SOURCE,
) -> Any:
    """Filas mal formadas como registros de bronze.ingestion_errors.

    El payload lleva la línea cruda (record) y la fila completa tal como se interpretó (parsed).
    Pedir todas las columnas no es un detalle: si la consulta usa solo algunas, Spark lee solo esas
    y no detecta que la fila tiene campos de más o de menos. _ingested_at es el momento de este
    intento (fijo, no current_timestamp) para poder contar después lo que se registró.
    """
    from pyspark.sql import functions as F

    return df.where(F.col(CORRUPT_COLUMN).isNotNull()).select(
        F.lit(source).alias("source"),
        F.lit(file.table).alias("target_table"),
        F.lit("malformed_row").alias("error_type"),
        F.lit(f"La fila no tiene las {len(file.columns)} columnas esperadas").alias("error_message"),
        F.to_json(F.struct(
            F.lit(file.path).alias("file"),
            F.col(CORRUPT_COLUMN).alias("record"),
            F.struct(*[F.col(f"`{c}`") for c in file.columns]).alias("parsed"),
        )).alias("payload"),
        F.lit(batch_id).alias("_batch_id"),
        F.lit(ingested_at).cast("timestamp").alias("_ingested_at"),
    )


def count_logged_bad_rows(
    spark: Any, errors_table: str, file: SourceFile, *, batch_id: str, ingested_at: datetime,
) -> int:
    """Filas mal formadas registradas en este intento (mismo lote, tabla y momento)."""
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(errors_table):
        return 0
    return (
        spark.table(errors_table)
        .where(
            (F.col("_batch_id") == batch_id)
            & (F.col("target_table") == file.table)
            & (F.col("error_type") == "malformed_row")
            & (F.col("_ingested_at") == F.lit(ingested_at).cast("timestamp"))
        )
        .count()
    )


def bronze_df(df: Any, file: SourceFile, *, batch_id: str, source: str = F1_SOURCE) -> Any:
    """Filas bien formadas, columnas del CSV + linaje: el mismo formato que el notebook."""
    from pyspark.sql import functions as F

    return (
        df.where(F.col(CORRUPT_COLUMN).isNull())
        .select(*[F.col(f"`{c}`") for c in file.columns])
        .withColumn("_source", F.lit(source))
        .withColumn("_source_file", F.lit(file.path))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def load_file(
    spark: Any,
    file: SourceFile,
    *,
    batch_id: str,
    errors_table: str,
    max_bad_rows: int,
    ingested_at: datetime,
    dry_run: bool = False,
) -> FileResult:
    """Revisa el encabezado, cuenta filas mal formadas y (si no es dry-run) reemplaza la tabla."""
    result = FileResult(file)
    try:
        problem = header_problem(read_header(spark, file.path), file.columns)
    except Exception as err:  # archivo inexistente, sin permisos, volumen mal escrito...
        result.error = f"no se pudo leer: {type(err).__name__}: {str(err).splitlines()[0][:300]}"
        if not dry_run:
            append_errors(spark, [file_error_record(
                file, "file_unreadable", result.error, batch_id=batch_id, ingested_at=ingested_at,
            )], errors_table)
        return result
    if problem:
        result.error = f"encabezado inesperado: {problem}"
        if not dry_run:
            append_errors(spark, [file_error_record(
                file, "unexpected_header", result.error, batch_id=batch_id, ingested_at=ingested_at,
            )], errors_table)
        return result
    if dry_run:
        result.loaded = True  # el encabezado está bien; no se lee el archivo entero
        return result

    raw = read_csv(spark, file)
    # Se escriben primero y se cuentan después: contar sobre el CSV dejaría que Spark lea solo
    # algunas columnas y no detecte las filas mal formadas (ver bad_rows_df).
    append_errors_df(bad_rows_df(raw, file, batch_id=batch_id, ingested_at=ingested_at), errors_table)
    result.bad_rows = count_logged_bad_rows(
        spark, errors_table, file, batch_id=batch_id, ingested_at=ingested_at,
    )
    if exceeds_bad_rows(result.bad_rows, max_bad_rows):
        result.error = (
            f"{result.bad_rows:,} filas mal formadas (máximo permitido: {max_bad_rows}); "
            "la tabla no se reemplazó"
        )
        append_errors(spark, [file_error_record(
            file, "too_many_bad_rows", result.error, batch_id=batch_id, ingested_at=ingested_at,
        )], errors_table)
        return result

    write_table(spark, bronze_df(raw, file, batch_id=batch_id), file)
    result.rows = spark.table(file.table).count()
    result.loaded = True
    return result


def write_table(spark: Any, df: Any, file: SourceFile) -> None:
    """Reemplazo completo (re-ejecutable) y comentarios en Unity Catalog."""
    df.write.format("delta").mode("overwrite").saveAsTable(file.table)
    _comment_table(spark, file)


def _sql_string(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _comment_table(spark: Any, file: SourceFile) -> None:
    spark.sql(f"COMMENT ON TABLE {file.table} IS {_sql_string(table_comment(file.kind))}")
    for column, text in {**COLUMN_COMMENTS[file.kind], **LINEAGE_COMMENTS}.items():
        spark.sql(f"ALTER TABLE {file.table} ALTER COLUMN `{column}` COMMENT {_sql_string(text)}")
