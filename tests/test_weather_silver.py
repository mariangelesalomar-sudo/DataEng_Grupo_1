from datetime import date, datetime

import pytest

from tpi_vuelos.config import load_config
from tpi_vuelos.tasks.silver_weather import parse_args
from tpi_vuelos.weather import silver as ws

NY, ATL_OFFSET = "America/New_York", -18000


def reloj(api_time, offset=ATL_OFFSET, tz=NY):
    return ws.api_time_to_clock(api_time, offset, tz)[1]


# --- conversión de horas (lo verificado con la API) --------------------------

def test_invierno_la_hora_de_la_api_coincide_con_el_reloj():
    assert reloj("2015-01-15T14:00") == datetime(2015, 1, 15, 14, 0)


def test_verano_la_hora_de_la_api_va_una_hora_atrasada():
    # Lo comprobado: el 1/7 la API sigue en GMT-5 y Atlanta estaba en GMT-4
    assert reloj("2015-07-01T14:00") == datetime(2015, 7, 1, 15, 0)


def test_utc_se_calcula_restando_el_desfase():
    utc, _ = ws.api_time_to_clock("2015-07-01T14:00", ATL_OFFSET, NY)
    assert utc == datetime(2015, 7, 1, 19, 0)


def test_8_de_marzo_la_hora_02_de_la_api_es_las_03_del_reloj():
    assert reloj("2015-03-08T01:00") == datetime(2015, 3, 8, 1, 0)
    assert reloj("2015-03-08T02:00") == datetime(2015, 3, 8, 3, 0)


def test_8_de_marzo_el_reloj_tiene_23_horas_sin_la_02():
    horas = [reloj(f"2015-03-08T{h:02d}:00") for h in range(24)]
    del_dia = sorted(t.hour for t in horas if t.date() == date(2015, 3, 8))
    assert len(del_dia) == 23 and 2 not in del_dia


def test_1_de_noviembre_la_01_del_reloj_aparece_dos_veces():
    # Por eso silver conserva solo la primera (la de horario de verano)
    assert reloj("2015-11-01T00:00") == reloj("2015-11-01T01:00") == datetime(2015, 11, 1, 1, 0)


def test_arizona_y_hawai_no_usan_horario_de_verano():
    assert reloj("2015-07-01T14:00", -25200, "America/Phoenix") == datetime(2015, 7, 1, 14, 0)
    assert reloj("2015-07-01T14:00", -36000, "Pacific/Honolulu") == datetime(2015, 7, 1, 14, 0)


def test_la_ultima_hora_de_julio_de_la_api_es_el_1_de_agosto_en_el_reloj():
    assert reloj("2015-07-31T23:00", -21600, "America/Chicago") == datetime(2015, 8, 1, 0, 0)


def test_casos_del_autocontrol_de_spark_tienen_los_resultados_esperados():
    # Lo que Spark tiene que dar en verify_time_conversion
    esperado = [
        datetime(2015, 1, 15, 14), datetime(2015, 7, 1, 15), datetime(2015, 3, 8, 1),
        datetime(2015, 3, 8, 3), datetime(2015, 11, 1, 1), datetime(2015, 11, 1, 1),
        datetime(2015, 7, 1, 14), datetime(2015, 7, 1, 14), datetime(2015, 8, 1, 0),
    ]
    assert [ws.api_time_to_clock(*c)[1] for c in ws.TIME_CASES] == esperado


# --- lectura de bronze y SQL -------------------------------------------------

def test_se_lee_un_dia_de_margen_de_bronze():
    assert ws.bronze_window(date(2015, 5, 1), date(2015, 8, 31)) == (date(2015, 4, 30), date(2015, 9, 1))


def test_esquema_del_json_incluye_las_variables_pedidas():
    ddl = ws.response_schema_ddl(["temperature_2m", "precipitation"])
    assert "utc_offset_seconds INT" in ddl and "timezone STRING" in ddl
    assert "temperature_2m: ARRAY<DOUBLE>" in ddl and "time: ARRAY<STRING>" in ddl


def test_sql_convierte_la_hora_y_deja_una_fila_por_hora_local():
    variables = load_config()["weather"]["hourly_variables"]
    sql = ws.transform_sql("v", variables)
    assert "convert_timezone('UTC', timezone, weather_ts_utc)" in sql
    assert "make_interval(0, 0, 0, 0, 0, 0, j.utc_offset_seconds)" in sql
    assert "dup_local = 1" in sql and "dup_utc = 1" in sql
    for v in variables:
        assert f"j.hourly.{v}[pos] AS {v}" in sql


# --- controles de calidad ----------------------------------------------------

def test_controles_sin_fallas_no_bloquean():
    results = ws.results_from_counts({}, total=100)
    assert all(r.passed for r in results)
    assert ws.blocking_failures(results) == []


def test_control_de_error_que_falla_bloquea_y_uno_de_aviso_no():
    results = ws.results_from_counts({"precipitacion_no_negativa": 2, "variables_sin_nulos": 5}, total=100)
    bloqueantes = ws.blocking_failures(results)
    assert [r.check_name for r in bloqueantes] == ["precipitacion_no_negativa"]


def test_controles_extra_se_suman_a_los_resultados():
    extra = [ws.CheckResult("clave_unica", "error", 1, 100)]
    results = ws.results_from_counts({}, 100, extra)
    assert results[-1].check_name == "clave_unica"
    assert [r.check_name for r in ws.blocking_failures(results)] == ["clave_unica"]


def test_nombres_de_controles_son_unicos_y_severidades_validas():
    nombres = [c.name for c in ws.CHECKS]
    assert len(nombres) == len(set(nombres))
    assert {c.severity for c in ws.CHECKS} <= {"error", "warn"}


# --- tarea y configuración ---------------------------------------------------

def test_configuracion_tiene_las_tablas_de_silver():
    w = load_config()["weather"]
    assert (w["hourly_table"], w["dq_table"]) == ("weather_hourly", "dq_results")


def test_argumentos_de_la_tarea():
    a = parse_args([])
    assert (a.catalog, a.start_date, a.end_date, a.batch_id) == ("", "", "", "")
    a = parse_args(["--start-date", "2015-03-01", "--end-date", "2015-03-31"])
    assert (a.start_date, a.end_date) == ("2015-03-01", "2015-03-31")
