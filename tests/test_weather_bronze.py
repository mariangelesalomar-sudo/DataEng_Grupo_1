import json
from datetime import date, datetime, timezone

import pytest

from tpi_vuelos.config import load_config
from tpi_vuelos.tasks.bronze_weather import is_true, parse_args
from tpi_vuelos.weather import bronze as wb
from tpi_vuelos.weather.open_meteo import Airport

ATL = Airport("ATL", 33.64044, -84.42694)
ORD = Airport("ORD", 41.9796, -87.90446)
DFW = Airport("DFW", 32.89595, -97.0372)
VARS = ("temperature_2m", "precipitation", "snowfall", "wind_speed_10m", "wind_gusts_10m", "cloud_cover")
NOW = datetime(2026, 12, 9, tzinfo=timezone.utc)


# --- períodos y tandas -------------------------------------------------------

def test_anio_completo_son_12_meses_calendario():
    periods = wb.month_periods(date(2015, 1, 1), date(2015, 12, 31))
    assert len(periods) == 12
    assert periods[0] == (date(2015, 1, 1), date(2015, 1, 31))
    assert periods[1] == (date(2015, 2, 1), date(2015, 2, 28))  # 2015 no es bisiesto
    assert periods[-1] == (date(2015, 12, 1), date(2015, 12, 31))


def test_rango_parcial_corta_el_primer_y_ultimo_mes():
    assert wb.month_periods(date(2015, 3, 15), date(2015, 4, 10)) == [
        (date(2015, 3, 15), date(2015, 3, 31)),
        (date(2015, 4, 1), date(2015, 4, 10)),
    ]


def test_rango_invertido_falla():
    with pytest.raises(ValueError):
        wb.month_periods(date(2015, 2, 1), date(2015, 1, 1))


def test_tandas_de_tamanio_fijo_y_la_ultima_mas_chica():
    assert list(wb.chunked([1, 2, 3, 4, 5], 2)) == [(1, 2), (3, 4), (5,)]
    with pytest.raises(ValueError):
        list(wb.chunked([1], 0))


# --- plan de llamadas --------------------------------------------------------

def test_plan_agrupa_aeropuertos_por_mes():
    plan = wb.plan_requests([ATL, ORD, DFW], date(2015, 1, 1), date(2015, 2, 28), VARS, 2)
    assert [(tuple(a.iata_code for a in r.airports), r.start.month) for r in plan] == [
        (("ATL", "ORD"), 1), (("DFW",), 1),
        (("ATL", "ORD"), 2), (("DFW",), 2),
    ]


def test_plan_saltea_lo_ya_cargado():
    loaded = {("ATL", date(2015, 1, 1), date(2015, 1, 31)), ("ORD", date(2015, 1, 1), date(2015, 1, 31))}
    plan = wb.plan_requests([ATL, ORD, DFW], date(2015, 1, 1), date(2015, 1, 31), VARS, 10, loaded)
    assert len(plan) == 1
    assert [a.iata_code for a in plan[0].airports] == ["DFW"]


def test_plan_vacio_si_todo_esta_cargado():
    loaded = {(a.iata_code, date(2015, 1, 1), date(2015, 1, 31)) for a in (ATL, ORD)}
    assert wb.plan_requests([ATL, ORD], date(2015, 1, 1), date(2015, 1, 31), VARS, 10, loaded) == []


def test_costo_de_50_aeropuertos_todo_2015_entra_en_el_presupuesto():
    airports = [Airport(f"A{i:02d}", 30.0, -90.0) for i in range(50)]
    plan = wb.plan_requests(airports, date(2015, 1, 1), date(2015, 12, 31), VARS, 10)
    weight = sum(r.weight for r in plan)
    assert len(plan) == 60  # 5 tandas x 12 meses
    assert 1300 < weight < 1310  # fórmula conservadora: 50 x 365/14 x 1
    assert weight < load_config()["weather"]["daily_weight_budget"]


def test_parametros_de_la_llamada_usan_fechas_del_periodo():
    r = wb.WeatherRequest((ATL, ORD), date(2015, 3, 1), date(2015, 3, 31), VARS)
    p = r.params()
    assert (p["start_date"], p["end_date"], p["timezone"]) == ("2015-03-01", "2015-03-31", "auto")
    assert p["latitude"] == "33.6404,41.9796"
    assert r.n_days == 31


# --- filas de bronze ---------------------------------------------------------

def _item(offset=-18000):
    return {"utc_offset_seconds": offset, "timezone": "America/New_York",
            "hourly": {"time": ["2015-03-01T00:00"], "temperature_2m": [5.0]}}


def test_una_fila_por_aeropuerto_con_su_bloque_sin_modificar():
    r = wb.WeatherRequest((ATL, ORD), date(2015, 3, 1), date(2015, 3, 31), VARS)
    payload = [_item(-18000), _item(-21600)]
    rows = wb.raw_records(r, payload, url="http://u", batch_id="lote1", ingested_at=NOW)
    assert len(rows) == 2
    fila = dict(zip(wb.RAW_COLUMNS, rows[0]))
    assert fila["iata_code"] == "ATL"
    assert (fila["period_start"], fila["period_end"]) == (date(2015, 3, 1), date(2015, 3, 31))
    assert json.loads(fila["response_json"]) == payload[0]
    assert json.loads(dict(zip(wb.RAW_COLUMNS, rows[1]))["response_json"])["utc_offset_seconds"] == -21600
    assert (fila["_source_file"], fila["_batch_id"], fila["_ingested_at"]) == ("http://u", "lote1", NOW)


def test_cada_fila_tiene_todas_las_columnas_del_esquema():
    r = wb.WeatherRequest((ATL,), date(2015, 3, 1), date(2015, 3, 31), VARS)
    (row,) = wb.raw_records(r, _item(), url="u", batch_id="b", ingested_at=NOW)
    assert len(row) == len(wb.RAW_COLUMNS) == wb.RAW_SCHEMA.count(",") + 1


def test_respuesta_sin_bloque_hourly_falla():
    r = wb.WeatherRequest((ATL,), date(2015, 3, 1), date(2015, 3, 31), VARS)
    with pytest.raises(ValueError, match="hourly"):
        wb.raw_records(r, {"error": True, "reason": "x"}, url="u", batch_id="b", ingested_at=NOW)


def test_cantidad_de_bloques_distinta_a_la_pedida_falla():
    r = wb.WeatherRequest((ATL, ORD), date(2015, 3, 1), date(2015, 3, 31), VARS)
    with pytest.raises(ValueError):
        wb.raw_records(r, [_item()], url="u", batch_id="b", ingested_at=NOW)


def test_error_genera_un_registro_por_aeropuerto_con_el_motivo():
    r = wb.WeatherRequest((ATL, ORD), date(2015, 3, 1), date(2015, 3, 31), VARS)
    rows = wb.error_records(r, TimeoutError("sin respuesta"), url="u",
                            target_table="c.bronze.weather_raw", batch_id="b", ingested_at=NOW)
    assert len(rows) == 2
    fila = dict(zip(wb.ERROR_COLUMNS, rows[0]))
    assert fila["error_type"] == "api_request_failed"
    assert fila["error_message"] == "TimeoutError: sin respuesta"
    assert json.loads(fila["payload"])["iata_code"] == "ATL"
    assert len(rows[0]) == wb.ERRORS_SCHEMA.count(",") + 1


def test_plan_descripto_en_texto():
    plan = wb.plan_requests([ATL], date(2015, 1, 1), date(2015, 1, 31), VARS, 10)
    assert wb.describe_plan(plan).startswith("1 llamadas, 1 aeropuertos")


# --- parámetros de la tarea --------------------------------------------------

def test_argumentos_vacios_usan_la_configuracion():
    a = parse_args([])
    assert (a.catalog, a.start_date, a.end_date, a.batch_id, a.dry_run) == ("", "", "", "", False)
    assert not is_true(a.force_reload)


def test_argumentos_del_job():
    a = parse_args(["--catalog", "vuelos_qa", "--start-date", "2015-03-01", "--end-date", "2015-03-31",
                    "--batch-id", "123", "--force-reload", "true", "--dry-run"])
    assert (a.catalog, a.start_date, a.end_date, a.batch_id, a.dry_run) == (
        "vuelos_qa", "2015-03-01", "2015-03-31", "123", True)
    assert is_true(a.force_reload)
