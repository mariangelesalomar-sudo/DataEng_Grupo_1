"""Lee CSV de ejemplo con un Spark local, como lo hace bronze de vuelos (sin escribir tablas).

Requiere pyspark y Java. Si no están instalados, estos tests se saltean.
"""

import json
from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")

from tpi_vuelos.bronze.errors import ERROR_COLUMNS  # noqa: E402
from tpi_vuelos.config import load_config  # noqa: E402
from tpi_vuelos.flights import bronze as fb  # noqa: E402

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]").appName("tests-bronze-vuelos")
        .config("spark.sql.ansi.enabled", "true")  # como serverless
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture
def airlines(tmp_path):
    """airlines.csv con una fila mal formada (un campo de más) y una con coma entre comillas."""
    path = tmp_path / "airlines.csv"
    path.write_text(
        "IATA_CODE,AIRLINE\n"
        "UA,United Air Lines Inc.\n"
        "AA,American Airlines Inc.\n"
        "XX,Mal,Formada\n"
        "US,\"US Airways, Inc.\"\n",
        encoding="utf-8",
    )
    base = fb.source_files(load_config())[0]
    return fb.SourceFile(base.kind, base.file_name, str(path), base.table, base.columns)


def test_lee_el_encabezado(spark, airlines):
    assert fb.read_header(spark, airlines.path) == list(fb.AIRLINES_COLUMNS)


def test_filas_buenas_con_linaje_y_todo_texto(spark, airlines):
    df = fb.bronze_df(fb.read_csv(spark, airlines), airlines, batch_id="b1")
    assert df.columns == [*fb.AIRLINES_COLUMNS, "_source", "_source_file", "_batch_id", "_ingested_at"]
    types = dict(df.dtypes)
    assert all(types[c] == "string" for c in fb.AIRLINES_COLUMNS)
    assert types["_ingested_at"] == "timestamp"
    rows = {r["IATA_CODE"]: r for r in df.collect()}
    assert set(rows) == {"UA", "AA", "US"}
    assert rows["US"]["AIRLINE"] == "US Airways, Inc."
    assert rows["UA"]["_source"] == fb.F1_SOURCE
    assert rows["UA"]["_source_file"] == airlines.path
    assert rows["UA"]["_batch_id"] == "b1"


def test_filas_mal_formadas_van_al_registro_de_errores(spark, airlines):
    now = datetime(2026, 12, 14, 10, 30, tzinfo=timezone.utc)
    bad = fb.bad_rows_df(fb.read_csv(spark, airlines), airlines, batch_id="b1", ingested_at=now)
    assert bad.columns == list(ERROR_COLUMNS)
    rows = bad.collect()
    assert len(rows) == 1
    assert rows[0]["error_type"] == "malformed_row"
    assert rows[0]["target_table"] == airlines.table
    payload = json.loads(rows[0]["payload"])
    assert payload["record"] == "XX,Mal,Formada"
    assert payload["file"] == airlines.path
    assert payload["parsed"]["IATA_CODE"] == "XX"
    assert rows[0]["_batch_id"] == "b1"


def test_el_csv_se_lee_entero(spark, airlines):
    """Contar sobre el CSV leyendo pocas columnas no ve las filas malas: por eso se cuentan
    después de registrarlas. Este test documenta ese comportamiento de Spark."""
    from pyspark.sql import functions as F

    raw = fb.read_csv(spark, airlines)
    full = raw.select("*").where(F.col(fb.CORRUPT_COLUMN).isNotNull())
    assert full.collect()[0]["IATA_CODE"] == "XX"
