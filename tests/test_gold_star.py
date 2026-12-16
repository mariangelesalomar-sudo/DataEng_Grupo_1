from datetime import date

import pytest

from tpi_vuelos.config import load_config
from tpi_vuelos.gold import queries as gq
from tpi_vuelos.gold import star as gs
from tpi_vuelos.tasks.gold_star import parse_args, star_tables

T = gs.WeatherThresholds.from_config(load_config()["gold"])


# --- categorías de clima ------------------------------------------------------------

def test_umbrales_de_config():
    assert (T.rain_min_mm, T.rain_moderate_min_mm, T.rain_heavy_min_mm) == (0.1, 2.5, 7.6)
    assert (T.wind_moderate_min_kmh, T.wind_strong_min_kmh, T.wind_gust_strong_min_kmh) == (20.0, 39.0, 74.0)
    assert T.snow_min_cm == 0.1


def test_umbrales_desordenados_fallan():
    with pytest.raises(ValueError):
        gs.WeatherThresholds(0.1, 8.0, 2.5, 20, 39, 74, 0.1, 0)
    with pytest.raises(ValueError):
        gs.WeatherThresholds(0.1, 2.5, 7.6, 39, 20, 74, 0.1, 0)
    with pytest.raises(ValueError):
        gs.WeatherThresholds(0.1, 2.5, 7.6, 20, 39, 30, 0.1, 0)


@pytest.mark.parametrize("mm, expected", [
    (0.0, "Sin lluvia"), (0.09, "Sin lluvia"), (0.1, "Leve"), (2.49, "Leve"),
    (2.5, "Moderada"), (7.6, "Moderada"), (7.7, "Fuerte"), (None, None),
])
def test_categoria_de_precipitacion_en_los_bordes(mm, expected):
    assert gs.precipitation_category(mm, T) == expected


@pytest.mark.parametrize("kmh, gust, expected", [
    (0.0, None, "Leve"), (19.9, 30.0, "Leve"), (20.0, 35.0, "Moderado"), (38.9, 60.0, "Moderado"),
    (39.0, 50.0, "Fuerte"), (None, 90.0, None),
    # Ráfagas: con 74 km/h o más el viento es "Fuerte" aunque el sostenido sea leve
    (15.0, 73.9, "Leve"), (15.0, 74.0, "Fuerte"), (25.0, 80.0, "Fuerte"),
])
def test_categoria_de_viento_con_rafagas(kmh, gust, expected):
    assert gs.wind_category(kmh, gust, T) == expected


def test_nieve_y_helada():
    assert gs.has_snow(0.0, T) is False and gs.has_snow(0.1, T) is True and gs.has_snow(None, T) is None
    assert gs.has_frost(0.0, T) is False and gs.has_frost(-0.1, T) is True and gs.has_frost(None, T) is None


def test_dim_weather_tiene_las_48_combinaciones_sin_repetir():
    members = gs.weather_members()
    assert len(members) == 4 * 3 * 2 * 2 == 48
    assert len({m[:6] for m in members}) == 48
    assert len({m[6] for m in members}) == 48  # descripciones distintas


def test_descripcion_legible():
    assert gs.weather_description("Moderada", "Fuerte", True, False) == "Lluvia moderada, viento fuerte, con nieve"
    assert gs.weather_description("Sin lluvia", "Leve", False, True) == "Sin lluvia, viento leve, con helada"


# --- SQL ------------------------------------------------------------------------

def fact(top_n=50):
    return gs.fact_sql(
        flights="f", weather_hourly="wh", weather_airports="wa", dim_airline="da", dim_airport="dp",
        dim_weather="dw", start=date(2015, 1, 1), end=date(2015, 12, 31), top_n=top_n,
        delay_threshold=15, thresholds=T, batch_id="b1",
    )


def test_hechos_cruzan_el_clima_por_origen_y_hora_redondeada_solo_top_n():
    sql = fact(top_n=50)
    assert "wa.rank <= 50" in sql
    assert "w.weather_ts_local = f.scheduled_departure_hour_local" in sql
    assert "w.iata_code = f.origin_airport" in sql


def test_hechos_usan_miembro_desconocido_para_todas_las_dimensiones():
    sql = fact()
    for key in ("airline_key", "origin_airport_key", "destination_airport_key", "weather_key"):
        assert f"{gs.UNKNOWN_KEY}) AS {key}" in sql


def test_hechos_incluyen_cancelados_y_desviados():
    sql = fact()
    assert "is_cancelled" in sql and "is_diverted" in sql
    assert "WHERE flight_date BETWEEN DATE'2015-01-01' AND DATE'2015-12-31'" in sql
    assert "NOT x.is_cancelled" in sql  # is_completed se calcula, no se filtra


def test_dim_date_cubre_el_rango_pedido():
    sql = gs.dim_date_sql(date(2015, 1, 1), date(2015, 12, 31), "hc_view")
    assert "DATE'2015-01-01'" in sql and "DATE'2015-12-31'" in sql and "yyyyMMdd" in sql
    assert "LEFT JOIN hc_view hc ON hc.calendar_date = days.d" in sql


def test_controles_de_integridad_son_bloqueantes():
    by_name = {c.name: c.severity for c in gs.FACT_CHECKS}
    assert len(by_name) == len(gs.FACT_CHECKS)
    for name in ("fecha_en_dim_date", "aerolinea_en_dim_airline", "origen_en_dim_airport",
                 "destino_en_dim_airport", "clima_en_dim_weather"):
        assert by_name[name] == "error"


def test_filas_distintas_de_silver_bloquean():
    assert gs.rows_match_result(100, 100).passed
    r = gs.rows_match_result(99, 100)
    assert (r.failed_rows, r.severity) == (1, "error")


def test_permiso_de_lectura_para_la_catedra():
    stmts = gs.grant_read_sql("vuelos_grupo_1", "gold", "catedra@austral.edu.ar")
    assert stmts == [
        "GRANT USE CATALOG ON CATALOG vuelos_grupo_1 TO `catedra@austral.edu.ar`",
        "GRANT USE SCHEMA, SELECT ON SCHEMA vuelos_grupo_1.gold TO `catedra@austral.edu.ar`",
    ]


# --- consultas -------------------------------------------------------------------

NAMES = {p: f"cat.gold.{p}" for p in gq.PLACEHOLDERS}


@pytest.mark.parametrize("query", gq.QUERIES, ids=lambda q: q.name)
def test_consultas_usan_solo_hechos_y_dimensiones(query):
    sql = gq.render(query, NAMES)
    assert "{" not in sql
    assert "silver" not in sql.lower() and "bronze" not in sql.lower()
    assert "cat.gold.fact_flights" in sql


def test_consulta_con_marcador_sin_tabla_falla():
    with pytest.raises(KeyError):
        gq.render(gq.QUERIES[0], {"fact_flights": "x"})


def test_consulta_de_rutas_exige_1000_vuelos_y_devuelve_10():
    sql = gq.render(gq.QUERIES[2], NAMES)
    assert ">= 1000" in sql and "LIMIT 10" in sql


# --- tarea y configuración --------------------------------------------------------

def test_configuracion_de_gold():
    cfg = load_config()
    assert cfg["gold"]["weather_top_n"] == 50
    t = star_tables(cfg)
    assert t.fact == "vuelos_grupo_1.gold.fact_flights"
    assert t.dim_weather == "vuelos_grupo_1.gold.dim_weather"


def test_argumentos_de_la_tarea():
    a = parse_args([])
    assert (a.catalog, a.start_date, a.end_date, a.batch_id, a.dry_run) == ("", "", "", "", False)
    a = parse_args(["--catalog", "otro", "--start-date", "2015-10-01", "--dry-run"])
    assert (a.catalog, a.start_date, a.dry_run) == ("otro", "2015-10-01", True)
