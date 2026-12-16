"""Tests de F3 (feriados de Nager.Date): sin red ni Spark."""

import json
from datetime import date, datetime, timezone

import pytest

from tpi_vuelos.bronze.errors import ERROR_COLUMNS
from tpi_vuelos.config import load_config
from tpi_vuelos.holidays import bronze as hb
from tpi_vuelos.holidays import silver as hs
from tpi_vuelos.holidays.nager import (
    F3_SOURCE,
    build_url,
    plan_years,
    validate_payload,
    years_for_range,
)
from tpi_vuelos.weather.open_meteo import fetch_json

# Recorte de la respuesta real de la API (formato v3)
SAMPLE = [
    {"date": "2015-01-01", "localName": "New Year's Day", "name": "New Year's Day", "countryCode": "US",
     "fixed": False, "global": True, "counties": None, "launchYear": None, "types": ["Public"]},
    {"date": "2015-02-12", "localName": "Lincoln's Birthday", "name": "Lincoln's Birthday",
     "countryCode": "US", "fixed": False, "global": False, "counties": ["US-CA", "US-IL"],
     "launchYear": None, "types": ["Observance"]},
    {"date": "2015-07-03", "localName": "Independence Day", "name": "Independence Day", "countryCode": "US",
     "fixed": False, "global": True, "counties": None, "launchYear": None, "types": ["Public"]},
]
NOW = datetime(2026, 12, 16, 15, 0, tzinfo=timezone.utc)


# --- nager -------------------------------------------------------------------

def test_url_por_anio_y_pais():
    assert build_url("https://date.nager.at/api/v3/PublicHolidays/", 2015, "us") == (
        "https://date.nager.at/api/v3/PublicHolidays/2015/US"
    )


def test_anios_con_extra_de_cada_lado():
    assert years_for_range(date(2015, 1, 1), date(2015, 12, 31), 1, 1) == [2014, 2015, 2016]
    assert years_for_range(date(2015, 3, 1), date(2015, 3, 31)) == [2015]
    assert years_for_range(date(2014, 6, 1), date(2015, 6, 1), 0, 1) == [2014, 2015, 2016]


def test_anios_rango_invertido_o_extra_negativo_fallan():
    with pytest.raises(ValueError):
        years_for_range(date(2015, 12, 31), date(2015, 1, 1))
    with pytest.raises(ValueError):
        years_for_range(date(2015, 1, 1), date(2015, 12, 31), -1, 0)


def test_plan_saltea_lo_cargado_salvo_force():
    assert plan_years([2014, 2015, 2016], {2015}) == [2014, 2016]
    assert plan_years([2014, 2015, 2016], {2014, 2015, 2016}) == []
    assert plan_years([2014, 2015, 2016], {2015}, force_reload=True) == [2014, 2015, 2016]


def test_payload_valido_se_devuelve_sin_cambios():
    assert validate_payload(SAMPLE, 2015, "US") is SAMPLE


@pytest.mark.parametrize(
    "payload",
    [
        {"type": "error", "title": "Not Found"},  # objeto de error en vez de lista
        [],  # lista vacía
        ["2015-01-01"],  # elementos que no son objetos
        [{"date": "2015-01-01"}],  # sin nombre
        [{"name": "New Year's Day"}],  # sin fecha
    ],
)
def test_payload_invalido_falla(payload):
    with pytest.raises(ValueError):
        validate_payload(payload, 2015, "US")


def test_fetch_json_lee_la_lista_de_la_api():
    # Se reusa el cliente del clima: con un opener falso no hay red
    got = fetch_json("http://x", opener=lambda _url: json.dumps(SAMPLE))
    assert got == SAMPLE


# --- bronze ------------------------------------------------------------------

def test_fila_de_bronze_guarda_la_respuesta_tal_cual():
    url = build_url("https://date.nager.at/api/v3/PublicHolidays", 2015, "US")
    row = hb.raw_record("us", 2015, SAMPLE, url=url, batch_id="b1", ingested_at=NOW)
    assert len(row) == len(hb.RAW_COLUMNS) == len(hb.RAW_SCHEMA.split(","))
    rec = dict(zip(hb.RAW_COLUMNS, row))
    assert rec["country_code"] == "US" and rec["year"] == 2015
    assert json.loads(rec["response_json"]) == SAMPLE
    assert rec["_source"] == F3_SOURCE and rec["_source_file"] == url and rec["_batch_id"] == "b1"


def test_fila_de_bronze_sin_lote_falla():
    with pytest.raises(ValueError):
        hb.raw_record("US", 2015, SAMPLE, url="u", batch_id="", ingested_at=NOW)


def test_registro_de_error_tiene_las_columnas_comunes():
    row = hb.error_record("US", 2016, TimeoutError("sin respuesta"), url="u",
                          target_table="c.bronze.holidays_raw", batch_id="b1", ingested_at=NOW)
    assert len(row) == len(ERROR_COLUMNS)
    rec = dict(zip(ERROR_COLUMNS, row))
    assert rec["source"] == F3_SOURCE and rec["error_type"] == "api_request_failed"
    assert "TimeoutError" in rec["error_message"]
    assert json.loads(rec["payload"]) == {"country_code": "US", "year": 2016, "url": "u"}


def test_comentarios_cubren_todas_las_columnas_de_bronze():
    assert set(hb.RAW_COLUMN_COMMENTS) == set(hb.RAW_COLUMNS)


# --- silver ------------------------------------------------------------------

def test_sql_lee_el_json_y_arma_un_feriado_por_fila():
    sql = hs.transform_sql("_v")
    assert "from_json(response_json" in sql and "explode(items)" in sql and "FROM _v" in sql
    # Fechas con try_cast: una fecha mal formada queda en nulo (y la frena un control), no rompe con ANSI
    assert "try_cast(h.date AS DATE) AS holiday_date" in sql
    assert "coalesce(h.global, false) AS is_national" in sql


def test_sql_junta_las_entradas_repetidas_en_una_fila_por_clave():
    # Nager repite Columbus Day ("Public" en algunos estados y "Bank" en todo el país) y Good Friday
    sql = " ".join(hs.transform_sql("_v").split())
    assert "GROUP BY country_code, holiday_date, year, name" in sql
    for col in hs.KEY:
        assert col in sql.split("GROUP BY")[1]
    assert "bool_or(is_national) AS is_national" in sql  # nacional si alguna entrada lo es
    assert "array_distinct(flatten(collect_list(states)))" in sql  # unión de estados
    assert "array_distinct(flatten(collect_list(types)))" in sql  # unión de tipos
    assert "count(*) AS source_entries" in sql
    for field in ("date", "localName", "name", "countryCode", "global", "counties", "types"):
        assert f"{field}:" in hs.ITEM_SCHEMA_DDL


def test_controles_y_clave():
    names = [c.name for c in hs.CHECKS]
    assert len(names) == len(set(names))
    assert hs.KEY == ("country_code", "holiday_date", "name")
    assert {c.severity for c in hs.CHECKS} <= {"error", "warn"}


def test_comentarios_de_silver_sin_columnas_inventadas():
    # Todas las columnas del SQL (menos la auxiliar del día de la semana) tienen comentario
    expected = {
        "country_code", "holiday_date", "year", "name", "local_name", "is_national", "states", "types",
        "is_fixed_date", "day_of_week", "api_country_code", "source_entries",
        "_batch_id", "_source_ingested_at", "_processed_at",
    }
    assert set(hs.COLUMN_COMMENTS) == expected


def test_predicado_reemplaza_solo_pais_y_anios():
    assert hs.years_predicate("us", [2016, 2014, 2015]) == (
        "country_code = 'US' AND year >= 2014 AND year <= 2016"
    )


def test_controles_por_anio():
    results = {r.check_name: r for r in hs.year_checks(
        rows_by_year={2014: 15, 2015: 14},
        national_by_year={2014: 10, 2015: 3},
        years=[2014, 2015, 2016],
        expected_national_min=8,
        expected_national_max=11,
    )}
    falta = results["anios_sin_feriados"]
    assert (falta.severity, falta.failed_rows, falta.total_rows) == ("error", 1, 3)  # 2016 no está
    nacionales = results["feriados_nacionales_esperados"]
    assert (nacionales.severity, nacionales.failed_rows) == ("warn", 1)  # 2015 tiene 3


def test_controles_por_anio_todo_bien():
    results = hs.year_checks({2015: 14}, {2015: 10}, [2015], 8, 11)
    assert all(r.passed for r in results)


# --- config ------------------------------------------------------------------

def test_config_de_feriados():
    h = load_config()["holidays"]
    assert h["base_url"].startswith("https://date.nager.at/")
    assert h["country_code"] == "US"
    assert h["extra_years_before"] >= 0 and h["extra_years_after"] >= 0
    assert h["expected_national_min"] <= h["expected_national_max"]
    assert h["errors_table"] == load_config()["weather"]["errors_table"]  # misma tabla de errores
