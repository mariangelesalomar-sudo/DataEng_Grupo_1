import urllib.error

import pytest

from tpi_vuelos.weather import open_meteo as om
from tpi_vuelos.weather.open_meteo import Airport

ATL = Airport("ATL", 33.64, -84.43)
ORD = Airport("ORD", 41.98, -87.90)
VARS = [
    "temperature_2m",
    "precipitation",
    "snowfall",
    "wind_speed_10m",
    "wind_gusts_10m",
    "cloud_cover",
]


# --- costo -------------------------------------------------------------------

def test_peso_de_un_aeropuerto_un_anio_seis_variables_es_15_6():
    # Caso de la consigna: "Para un aeropuerto, un año y 6 variables el peso es ≈ 15,6"
    assert round(om.estimate_weight(1, 365, 6), 1) == 15.6


def test_peso_de_50_aeropuertos_queda_cerca_de_780():
    # Caso de la consigna: "para 50 aeropuertos, ≈ 780"
    assert 780 <= om.estimate_weight(50, 365, 6) <= 790


def test_peso_negativo_falla():
    with pytest.raises(ValueError):
        om.estimate_weight(-1, 365, 6)


def test_presupuesto_excedido_corta_antes_de_pedir():
    om.check_daily_budget(10_000, 10_000)  # justo en el límite: pasa
    with pytest.raises(RuntimeError):
        om.check_daily_budget(10_001, 10_000)


# --- parámetros y respuesta --------------------------------------------------

def test_parametros_mantienen_orden_de_aeropuertos_y_timezone_auto():
    p = om.build_query_params([ATL, ORD], "2015-01-01", "2015-12-31", VARS)
    assert p["latitude"] == "33.6400,41.9800"
    assert p["longitude"] == "-84.4300,-87.9000"
    assert p["timezone"] == "auto"
    assert p["hourly"].split(",") == VARS


def test_sin_aeropuertos_falla():
    with pytest.raises(ValueError):
        om.build_query_params([], "2015-01-01", "2015-12-31", VARS)


def test_respuesta_de_una_ubicacion_se_envuelve_en_lista():
    item = {"utc_offset_seconds": -18000, "hourly": {"time": ["t1"], "precipitation": [0.0]}}
    assert om.pair_with_airports(item, [ATL]) == [(ATL, item)]


def test_respuesta_de_varias_ubicaciones_respeta_el_orden():
    payload = [{"id": "a"}, {"id": "b"}]
    pairs = om.pair_with_airports(payload, [ATL, ORD])
    assert [a.iata_code for a, _ in pairs] == ["ATL", "ORD"]
    assert [i["id"] for _, i in pairs] == ["a", "b"]


def test_cantidad_de_ubicaciones_distinta_falla():
    with pytest.raises(ValueError):
        om.pair_with_airports([{}, {}], [ATL])


def test_filas_horarias_incluyen_clave_aeropuerto_y_offset():
    item = {
        "utc_offset_seconds": -18000,
        "hourly": {
            "time": ["2015-01-01T00:00", "2015-01-01T01:00"],
            "precipitation": [0.0, 0.2],
        },
    }
    assert om.hourly_rows(ATL, item) == [
        {"iata_code": "ATL", "time_local": "2015-01-01T00:00", "utc_offset_seconds": -18000, "precipitation": 0.0},
        {"iata_code": "ATL", "time_local": "2015-01-01T01:00", "utc_offset_seconds": -18000, "precipitation": 0.2},
    ]


def test_variables_de_largo_distinto_al_de_time_falla():
    item = {"utc_offset_seconds": 0, "hourly": {"time": ["t1", "t2"], "precipitation": [0.0]}}
    with pytest.raises(ValueError):
        om.hourly_rows(ATL, item)


# --- reintentos --------------------------------------------------------------

def test_fetch_reintenta_ante_429_y_despues_devuelve(monkeypatch):
    monkeypatch.setattr(om.time, "sleep", lambda s: None)
    respuestas = iter([urllib.error.HTTPError("u", 429, "Too Many Requests", None, None), b'{"ok": true}'])

    def opener(url):
        r = next(respuestas)
        if isinstance(r, Exception):
            raise r
        return r

    assert om.fetch_json("u", opener=opener) == {"ok": True}


def test_fetch_no_reintenta_ante_400():
    llamadas = []

    def opener(url):
        llamadas.append(url)
        raise urllib.error.HTTPError("u", 400, "Bad Request", None, None)

    with pytest.raises(urllib.error.HTTPError):
        om.fetch_json("u", opener=opener)
    assert len(llamadas) == 1


def test_fetch_reintenta_ante_corte_de_red(monkeypatch):
    monkeypatch.setattr(om.time, "sleep", lambda s: None)
    respuestas = iter([urllib.error.URLError("sin conexión"), TimeoutError(), b"[]"])

    def opener(url):
        r = next(respuestas)
        if isinstance(r, Exception):
            raise r
        return r

    assert om.fetch_json("u", opener=opener) == []


# --- peso conservador y límite de velocidad ----------------------------------

def test_peso_conservador_nunca_baja_de_1_por_ubicacion():
    assert om.request_weight(1, 7, 6) == 1.0          # menos de 14 días y de 10 variables
    assert om.request_weight(10, 31, 6) == pytest.approx(10 * 31 / 14)
    assert om.request_weight(1, 14, 20) == 2.0
    with pytest.raises(ValueError):
        om.request_weight(-1, 1, 1)


class FakeClock:
    def __init__(self):
        self.t = 0.0
        self.sleeps = []

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.sleeps.append(s)
        self.t += s


def test_limitador_deja_pasar_mientras_entra_en_la_ventana():
    clock = FakeClock()
    lim = om.RateLimiter([(60, 100)], clock=clock, sleep=clock.sleep)
    assert lim.acquire(40) == 0
    assert lim.acquire(60) == 0
    assert clock.sleeps == []


def test_limitador_espera_a_que_se_libere_la_ventana():
    clock = FakeClock()
    lim = om.RateLimiter([(60, 100)], clock=clock, sleep=clock.sleep)
    lim.acquire(60)
    clock.t = 10
    assert lim.acquire(60) == pytest.approx(50.5)  # espera a que venza la llamada de t=0
    assert clock.t == pytest.approx(60.5)


def test_limitador_respeta_la_ventana_mas_restrictiva():
    clock = FakeClock()
    lim = om.RateLimiter([(60, 1000), (3600, 100)], clock=clock, sleep=clock.sleep)
    lim.acquire(80)
    clock.t = 120  # ya pasó el minuto, pero no la hora
    assert lim.acquire(80) == pytest.approx(3600 - 120 + 0.5)


def test_llamada_mas_pesada_que_el_limite_pasa_sola():
    clock = FakeClock()
    lim = om.RateLimiter([(60, 100)], clock=clock, sleep=clock.sleep)
    assert lim.acquire(250) == 0


def test_fetch_agota_reintentos_y_falla(monkeypatch):
    monkeypatch.setattr(om.time, "sleep", lambda s: None)

    def opener(url):
        raise urllib.error.HTTPError("u", 503, "Unavailable", None, None)

    with pytest.raises(urllib.error.HTTPError):
        om.fetch_json("u", max_retries=2, opener=opener)
