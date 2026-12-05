import pytest

from tpi_vuelos.weather.airports import (
    AirportRef,
    is_iata,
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


def test_ordena_por_cantidad_de_vuelos_y_numera_desde_1():
    top = select_top_airports({"ORD": 200, "ATL": 300, "DFW": 100}, AIRPORTS, 2)
    assert [(a.rank, a.iata_code, a.flights) for a in top] == [(1, "ATL", 300), (2, "ORD", 200)]


def test_empate_lo_desempata_el_codigo_iata():
    top = select_top_airports({"ORD": 100, "DFW": 100, "ATL": 100}, AIRPORTS, 3)
    assert [a.iata_code for a in top] == ["ATL", "DFW", "ORD"]


def test_codigos_numericos_de_octubre_no_entran_al_ranking():
    # 10397 es el ID de BTS de ATL: no se traduce, solo no cuenta
    top = select_top_airports({"10397": 999_999, "ATL": 10, "ORD": 5}, AIRPORTS, 2)
    assert [a.iata_code for a in top] == ["ATL", "ORD"]


def test_resumen_de_origenes_excluidos():
    iata, excluded = split_origins({"ATL": 10, "10397": 7, "13930": 3, None: 1})
    assert iata == {"ATL": 10}
    assert (excluded.codes, excluded.flights) == (3, 11)


def test_coordenadas_se_convierten_a_numero():
    (atl,) = select_top_airports({"ATL": 1}, AIRPORTS, 1)
    assert (atl.latitude, atl.longitude) == (33.64044, -84.42694)
    assert atl.to_airport() == Airport("ATL", 33.64044, -84.42694)


def test_elegido_sin_coordenadas_corta_con_error():
    with pytest.raises(ValueError, match="ECP"):
        select_top_airports({"ECP": 500, "ATL": 10}, AIRPORTS, 2)


def test_sin_coordenadas_fuera_del_top_no_molesta():
    top = select_top_airports({"ATL": 500, "ECP": 1}, AIRPORTS, 1)
    assert [a.iata_code for a in top] == ["ATL"]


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


@pytest.mark.parametrize(
    "code, esperado",
    [("ATL", True), ("10397", False), ("atl", False), ("AT", False), ("", False), (None, False)],
)
def test_reconoce_codigos_iata(code, esperado):
    assert is_iata(code) is esperado
