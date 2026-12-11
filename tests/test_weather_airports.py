import pytest

from tpi_vuelos.config import load_config
from tpi_vuelos.tasks.weather_airports import parse_args
from tpi_vuelos.weather.airports import (
    SOURCE_AIRPORTS_CSV,
    AirportRef,
    CoordinateOverride,
    is_iata,
    parse_overrides,
    parse_top_n,
    select_top_airports,
    split_origins,
)
from tpi_vuelos.weather.open_meteo import Airport

AIRPORTS = {
    "ATL": AirportRef("Hartsfield-Jackson Atlanta", "33.64044", "-84.42694"),
    "ORD": AirportRef("Chicago O'Hare", "41.9796", "-87.90446"),
    "DFW": AirportRef("Dallas/Fort Worth", "32.89595", "-97.0372"),
    "DEN": AirportRef("Denver", "39.85841", "-104.667"),
    "ECP": AirportRef("Northwest Florida Beaches", None, None),
}
ECP_FIX = {"ECP": CoordinateOverride(30.357106, -85.795414, "https://ourairports.com/airports/KECP/")}


def codes(selection):
    return [a.iata_code for a in selection.airports]


# --- ranking -----------------------------------------------------------------

def test_ordena_por_cantidad_de_vuelos_y_numera_desde_1():
    top = select_top_airports({"ORD": 200, "ATL": 300, "DFW": 100}, AIRPORTS, 2).airports
    assert [(a.rank, a.iata_code, a.flights) for a in top] == [(1, "ATL", 300), (2, "ORD", 200)]


def test_empate_lo_desempata_el_codigo_iata():
    assert codes(select_top_airports({"ORD": 100, "DFW": 100, "ATL": 100}, AIRPORTS, 3)) == ["ATL", "DFW", "ORD"]


def test_codigos_numericos_de_octubre_no_entran_al_ranking():
    # 10397 es el ID de BTS de ATL: no se traduce, solo no cuenta
    assert codes(select_top_airports({"10397": 999_999, "ATL": 10, "ORD": 5}, AIRPORTS, 2)) == ["ATL", "ORD"]


def test_resumen_de_origenes_excluidos():
    iata, excluded = split_origins({"ATL": 10, "10397": 7, "13930": 3, None: 1})
    assert iata == {"ATL": 10}
    assert (excluded.codes, excluded.flights) == (3, 11)


def test_coordenadas_se_convierten_a_numero_y_citan_su_fuente():
    (atl,) = select_top_airports({"ATL": 1}, AIRPORTS, 1).airports
    assert (atl.latitude, atl.longitude) == (33.64044, -84.42694)
    assert atl.coordinates_source == SOURCE_AIRPORTS_CSV
    assert atl.to_airport() == Airport("ATL", 33.64044, -84.42694)


# --- N fijo: sin coordenadas corta -------------------------------------------

def test_elegido_sin_coordenadas_corta_con_error():
    with pytest.raises(ValueError, match="ECP"):
        select_top_airports({"ECP": 500, "ATL": 10}, AIRPORTS, 2)


def test_sin_coordenadas_fuera_del_top_no_molesta():
    assert codes(select_top_airports({"ATL": 500, "ECP": 1}, AIRPORTS, 1)) == ["ATL"]


def test_coordenada_fuera_de_rango_corta_con_error():
    airports = {"XXX": AirportRef("Mal cargado", "133.6", "-84.4")}
    with pytest.raises(ValueError, match="XXX"):
        select_top_airports({"XXX": 1}, airports, 1)


def test_elegido_que_no_esta_en_airports_corta_con_error():
    with pytest.raises(ValueError, match="ZZZ"):
        select_top_airports({"ZZZ": 500}, AIRPORTS, 1)


def test_pedir_mas_aeropuertos_de_los_que_hay_falla():
    with pytest.raises(ValueError):
        select_top_airports({"ATL": 1}, AIRPORTS, 2)


def test_n_invalido_falla():
    with pytest.raises(ValueError):
        select_top_airports({"ATL": 1}, AIRPORTS, 0)


# --- correcciones de coordenadas ---------------------------------------------

def test_correccion_completa_la_coordenada_faltante_y_cita_la_fuente():
    top = select_top_airports({"ECP": 500, "ATL": 10}, AIRPORTS, 2, ECP_FIX).airports
    ecp = top[0]
    assert (ecp.iata_code, ecp.latitude, ecp.longitude) == ("ECP", 30.357106, -85.795414)
    assert ecp.coordinates_source == "https://ourairports.com/airports/KECP/"
    assert ecp.name == "Northwest Florida Beaches"


def test_correccion_nunca_reemplaza_un_dato_valido_de_la_fuente():
    fix = {"ATL": CoordinateOverride(0.0, 0.0, "otra fuente")}
    (atl,) = select_top_airports({"ATL": 1}, AIRPORTS, 1, fix).airports
    assert (atl.latitude, atl.coordinates_source) == (33.64044, SOURCE_AIRPORTS_CSV)


# --- todos ("all") -----------------------------------------------------------

def test_todos_incluye_cada_origen_iata_y_deja_afuera_los_sin_coordenadas():
    sel = select_top_airports({"ATL": 3, "ECP": 2, "ORD": 1, "10397": 9}, AIRPORTS, None)
    assert codes(sel) == ["ATL", "ORD"]
    assert [a.rank for a in sel.airports] == [1, 2]
    assert len(sel.skipped) == 1 and "ECP" in sel.skipped[0]


def test_todos_con_correcciones_no_deja_a_nadie_afuera():
    sel = select_top_airports({"ATL": 3, "ECP": 2, "ORD": 1}, AIRPORTS, None, ECP_FIX)
    assert codes(sel) == ["ATL", "ECP", "ORD"]
    assert sel.skipped == []


# --- parámetros y configuración ----------------------------------------------

@pytest.mark.parametrize("valor, esperado", [(50, 50), ("50", 50), ("all", None), ("ALL", None), ("todos", None)])
def test_top_n_acepta_numero_o_all(valor, esperado):
    assert parse_top_n(valor) == esperado


@pytest.mark.parametrize("valor", ["0", -1, "muchos"])
def test_top_n_invalido_falla(valor):
    with pytest.raises(ValueError):
        parse_top_n(valor)


def test_correcciones_de_la_configuracion_son_las_3_de_ourairports():
    fixes = parse_overrides(load_config()["airport_coordinate_overrides"])
    assert set(fixes) == {"ECP", "PBG", "UST"}
    assert fixes["UST"].source.endswith("/KSGJ/")
    assert all(f.source.startswith("https://ourairports.com/") for f in fixes.values())


def test_correccion_sin_fuente_falla():
    with pytest.raises(ValueError, match="fuente"):
        parse_overrides({"ECP": {"latitude": 30.0, "longitude": -85.0}})


def test_correccion_con_coordenadas_invalidas_falla():
    with pytest.raises(ValueError):
        parse_overrides({"ECP": {"latitude": 300.0, "longitude": -85.0, "source": "x"}})


def test_correccion_con_codigo_invalido_falla():
    with pytest.raises(ValueError):
        parse_overrides({"ecp": {"latitude": 30.0, "longitude": -85.0, "source": "x"}})


def test_argumentos_de_la_tarea():
    assert parse_args([]).top_n == ""
    a = parse_args(["--top-n", "all", "--dry-run"])
    assert (a.top_n, a.dry_run) == ("all", True)


@pytest.mark.parametrize(
    "code, esperado",
    [("ATL", True), ("10397", False), ("atl", False), ("AT", False), ("", False), (None, False)],
)
def test_reconoce_codigos_iata(code, esperado):
    assert is_iata(code) is esperado
