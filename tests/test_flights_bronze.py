import json
from datetime import datetime, timezone

import pytest

from tpi_vuelos.bronze.errors import ERROR_COLUMNS, ERRORS_SCHEMA
from tpi_vuelos.config import load_config
from tpi_vuelos.flights import bronze as fb
from tpi_vuelos.tasks.bronze_flights import build_config, parse_args

NOW = datetime(2026, 12, 14, tzinfo=timezone.utc)


# --- archivos y tablas ---------------------------------------------------------

def test_mismas_tablas_y_rutas_que_el_notebook():
    files = fb.source_files(load_config())
    assert [f.file_name for f in files] == ["airlines.csv", "airports.csv", "flights.csv"]
    assert [f.table for f in files] == [
        "vuelos_grupo_1.bronze.airlines",
        "vuelos_grupo_1.bronze.airports",
        "vuelos_grupo_1.bronze.flights",
    ]
    assert files[2].path == "/Volumes/vuelos_grupo_1/bronze/flights_raw/flights.csv"


def test_las_tablas_son_las_que_lee_silver():
    cfg = load_config()
    tables = {f.kind: f.table.rsplit(".", 1)[1] for f in fb.source_files(cfg)}
    assert tables == {
        "flights": cfg["flights"]["bronze_table"],
        "airlines": cfg["flights"]["bronze_airlines_table"],
        "airports": cfg["flights"]["bronze_airports_table"],
    }


def test_el_catalogo_se_pisa_por_parametro():
    cfg = load_config(overrides={"environment.catalog": "otro"})
    assert all(f.table.startswith("otro.bronze.") for f in fb.source_files(cfg))
    assert fb.source_files(cfg)[0].path.startswith("/Volumes/otro/bronze/")


def test_columnas_que_usa_silver_estan_en_el_contrato():
    for col in ("YEAR", "MONTH", "DAY", "AIRLINE", "ORIGIN_AIRPORT", "SCHEDULED_DEPARTURE", "CANCELLED"):
        assert col in fb.FLIGHTS_COLUMNS
    assert len(fb.FLIGHTS_COLUMNS) == 31
    assert "IATA_CODE" in fb.AIRLINES_COLUMNS and "LATITUDE" in fb.AIRPORTS_COLUMNS


def test_todas_las_columnas_tienen_comentario():
    for kind, columns in (
        ("flights", fb.FLIGHTS_COLUMNS), ("airlines", fb.AIRLINES_COLUMNS), ("airports", fb.AIRPORTS_COLUMNS),
    ):
        assert set(fb.COLUMN_COMMENTS[kind]) == set(columns)
        assert "Kaggle" in fb.table_comment(kind)


# --- encabezado ----------------------------------------------------------------

def test_parse_header_saca_bom_y_espacios():
    assert fb.parse_header("﻿IATA_CODE, AIRLINE\r") == ["IATA_CODE", "AIRLINE"]
    assert fb.parse_header("") == []


def test_encabezado_correcto():
    assert fb.header_problem(["IATA_CODE", "AIRLINE"], fb.AIRLINES_COLUMNS) == ""


def test_encabezado_con_columna_faltante_y_sobrante():
    problem = fb.header_problem(["IATA_CODE", "NOMBRE"], fb.AIRLINES_COLUMNS)
    assert "faltan columnas: AIRLINE" in problem
    assert "sobran columnas: NOMBRE" in problem


def test_encabezado_en_otro_orden_o_vacio():
    assert "orden" in fb.header_problem(["AIRLINE", "IATA_CODE"], fb.AIRLINES_COLUMNS)
    assert "vacío" in fb.header_problem([], fb.AIRLINES_COLUMNS)


def test_esquema_todo_texto_con_columna_de_filas_malas():
    schema = fb.csv_schema(fb.AIRLINES_COLUMNS)
    assert schema == "`IATA_CODE` string, `AIRLINE` string, `_corrupt_record` string"


# --- filas mal formadas --------------------------------------------------------

def test_umbral_de_filas_mal_formadas():
    assert not fb.exceeds_bad_rows(0, 0)
    assert fb.exceeds_bad_rows(1, 0)
    assert not fb.exceeds_bad_rows(3, 5)
    with pytest.raises(ValueError):
        fb.exceeds_bad_rows(0, -1)


def test_registro_de_error_de_archivo():
    file = fb.source_files(load_config())[2]
    row = fb.file_error_record(file, "file_unreadable", "no existe", batch_id="b1", ingested_at=NOW)
    record = dict(zip(ERROR_COLUMNS, row))
    assert len(row) == ERRORS_SCHEMA.count(",") + 1
    assert record["source"] == fb.F1_SOURCE
    assert record["target_table"] == "vuelos_grupo_1.bronze.flights"
    assert record["error_type"] == "file_unreadable"
    assert json.loads(record["payload"]) == {"file": file.path}
    assert record["_batch_id"] == "b1"


def test_resumen_de_resultados():
    files = fb.source_files(load_config())
    lines = fb.describe_results([
        fb.FileResult(files[0], loaded=True, rows=14),
        fb.FileResult(files[2], error="encabezado inesperado"),
    ])
    assert "OK" in lines[0] and "14 filas" in lines[0]
    assert "ERROR" in lines[1] and "encabezado inesperado" in lines[1]


# --- tarea ---------------------------------------------------------------------

def test_argumentos_de_la_tarea():
    args = parse_args(["--catalog", "c", "--batch-id", "123", "--max-bad-rows", "10", "--dry-run"])
    cfg = build_config(args)
    assert cfg["environment"]["catalog"] == "c"
    assert cfg["flights"]["max_bad_rows"] == 10
    assert args.batch_id == "123" and args.dry_run


def test_sin_argumentos_usa_la_config():
    cfg = build_config(parse_args([]))
    assert cfg["environment"]["catalog"] == "vuelos_grupo_1"
    assert cfg["flights"]["max_bad_rows"] == 0
