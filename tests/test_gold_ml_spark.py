"""Arma Gold B con un Spark local sobre vuelos de ejemplo (dry-run: no escribe tablas).

El vuelo objetivo es el AA 100 ATL-LGA del 15/2/2015 a las 14:35. Su ventana de historial va del
16/1 (D-30) al 13/2 (D-2). Alrededor hay vuelos justo afuera de la ventana (15/1, 14/2, el mismo
día y después) con demoras enormes: si alguno se filtrara, el historial cambiaría.

Requiere pyspark y Java; si no se puede levantar un Spark local, se saltea (ver tests/conftest.py).
"""

from datetime import date, datetime

import pytest

pytest.importorskip("pyspark")

from tpi_vuelos.config import load_config  # noqa: E402
from tpi_vuelos.gold import ml_training as ml  # noqa: E402
from tpi_vuelos.gold.star import WeatherThresholds  # noqa: E402

pytestmark = pytest.mark.spark

CFG = load_config()
P = ml.MlParams(**{**ml.MlParams.from_config(CFG).__dict__, "top_n": 1})  # solo ATL tiene clima
T = WeatherThresholds.from_config(CFG["gold"])
TARGET = 1
D = date(2015, 2, 15)

FLIGHT_SCHEMA = (
    "flight_id long, flight_date date, airline_code string, flight_number int, tail_number string, "
    "origin_airport string, destination_airport string, scheduled_departure_hhmm int, "
    "scheduled_departure_local timestamp_ntz, scheduled_departure_hour_local timestamp_ntz, "
    "scheduled_arrival_hhmm int, scheduled_time int, distance int, departure_time_hhmm int, "
    "departure_delay int, taxi_out int, wheels_off_hhmm int, elapsed_time int, air_time int, "
    "wheels_on_hhmm int, taxi_in int, arrival_time_hhmm int, arrival_delay int, air_system_delay int, "
    "security_delay int, airline_delay int, late_aircraft_delay int, weather_delay int, "
    "is_cancelled boolean, is_diverted boolean, cancellation_reason string, is_arrival_delayed_15 boolean"
)
WEATHER_SCHEMA = (
    "iata_code string, weather_ts_local timestamp_ntz, temperature_2m double, precipitation double, "
    "snowfall double, wind_speed_10m double, wind_gusts_10m double, cloud_cover double"
)


def flight(fid, day, hhmm=1435, origin="ATL", dest="LGA", number=100, arr_delay=5, cancelled=False,
           diverted=False, airline="AA"):
    dep = datetime(day.year, day.month, day.day, hhmm // 100, hhmm % 100)
    completed = not cancelled and not diverted
    arr = arr_delay if completed else None
    return (
        fid, day, airline, number, "N1", origin, dest, hhmm, dep, dep.replace(minute=0),
        (hhmm + 200) % 2400, 120, 760, None if cancelled else hhmm + 10, None if cancelled else 10,
        12, None, 120 if completed else None, 100 if completed else None, None, 6, None, arr,
        None, None, None, None, None, cancelled, diverted, "B" if cancelled else None,
        None if arr is None else arr >= 15,
    )


FLIGHTS = [
    flight(TARGET, D, arr_delay=30),
    flight(10, date(2015, 1, 15), arr_delay=600),           # D-31: afuera
    flight(11, date(2015, 1, 16), arr_delay=20),            # D-30: adentro (demorado)
    flight(12, date(2015, 2, 13), arr_delay=0),             # D-2: adentro (a horario)
    flight(13, date(2015, 2, 14), arr_delay=500),           # D-1: afuera (puede seguir en el aire)
    flight(14, D, hhmm=800, number=200, arr_delay=400),     # mismo día, más temprano: afuera
    flight(15, date(2015, 2, 16), arr_delay=300),           # D+1: afuera
    flight(16, date(2015, 2, 10), cancelled=True),          # cancelado en la ventana: no es historia
    flight(17, D, hhmm=1410, number=300, cancelled=True),   # cancelado después: cuenta en la congestión
    flight(18, D, origin="LGA", dest="ATL"),                # origen sin clima (top_n = 1)
    flight(19, D, hhmm=1450, number=400, diverted=True),
    flight(20, D, hhmm=310, number=500),                    # sin la hora de clima (03:00)
    flight(21, date(2015, 9, 10)),                          # validation
    flight(22, date(2015, 11, 10), hhmm=2330, arr_delay=45),  # test, cruza la medianoche
    flight(23, date(2015, 1, 1)),                           # sin historia
    flight(24, date(2015, 1, 3)),                           # 1 día de historia
    flight(25, D, hhmm=1455, number=600, arr_delay=None),   # completado sin demora de llegada
]
HOLIDAYS = "us_holidays"  # vista de tests/conftest.py: el 16/2/2015 es Washington's Birthday


def weather_rows(flights):
    """Una hora de clima por cada salida de ATL, salvo la de las 03:00 del 15/2."""
    hours = {(f[5], f[9]) for f in flights if f[5] == "ATL" and f[0] != 20}
    return [(iata, ts, 1.5, 3.0, 0.0, 15.0, 80.0, 50.0) for iata, ts in sorted(hours)]


def build(spark, flights):
    spark.createDataFrame(flights, FLIGHT_SCHEMA).createOrReplaceTempView("silver_flights")
    spark.createDataFrame(weather_rows(FLIGHTS), WEATHER_SCHEMA).createOrReplaceTempView("weather_hourly")
    spark.createDataFrame([(1, "ATL"), (2, "LGA")], "rank int, iata_code string").createOrReplaceTempView("wa")
    results = ml.build_ml_training(
        spark, flights="silver_flights", quarantine="", weather_hourly="weather_hourly", weather_airports="wa",
        holidays=HOLIDAYS, holiday_country="US", target=ml.MlTables("gold.t", "gold.d", "gold.e"), dq_table="dq", start=date(2015, 1, 1),
        end=date(2015, 12, 31), batch_id="test", params=P, thresholds=T, dry_run=True,
    )
    rows = {r["flight_id"]: r.asDict() for r in spark.table("_ml_training").collect()}
    reasons = {r["_exclusion_reason"]: r["n"] for r in spark.sql(
        "SELECT _exclusion_reason, count(*) AS n FROM _ml_scope GROUP BY 1").collect()}
    return results, rows, reasons


@pytest.fixture(scope="module")
def built(spark, us_holidays):
    return build(spark, FLIGHTS)


def test_controles_bloqueantes_en_cero(built):
    results, _, _ = built
    assert [r.check_name for r in results if r.severity == "error" and not r.passed] == []
    assert {r.check_name for r in results} >= {"embudo_cuadra", "filas_igual_a_poblacion", "clave_unica(flight_id)",
                                               "feriados_nacionales_de_todos_los_anios", "feriados_completos"}


def test_poblacion_y_motivos_de_exclusion(built):
    _, rows, reasons = built
    assert reasons == {None: 11, "cancelado": 2, "desviado": 1, "sin_demora_de_llegada": 1,
                       "origen_sin_clima": 1, "sin_clima_en_la_hora": 1}
    assert set(rows) == {TARGET, 10, 11, 12, 13, 14, 15, 21, 22, 23, 24}


def test_historial_solo_de_d30_a_d2(built):
    _, rows, _ = built
    t = rows[TARGET]
    # Solo entran el 16/1 (20 min, demorado) y el 13/2 (a horario)
    for key in ("route", "airline", "origin", "destination", "origin_hour", "flight_number"):
        assert t[f"hist_{key}_flights"] == 2, key
        assert t[f"hist_{key}_delay_rate"] == pytest.approx(0.5), key
    assert t["hist_route_avg_arrival_delay"] == pytest.approx(10.0)
    assert t["hist_window_days"] == 29


def test_el_dia_d2_entra_al_dia_siguiente(built):
    _, rows, _ = built
    # Para el 16/2 la ventana es del 17/1 al 14/2: entran el 13/2 (0 min) y el 14/2 (500 min)
    assert rows[15]["hist_route_flights"] == 2
    assert rows[15]["hist_route_avg_arrival_delay"] == pytest.approx(250.0)


def test_principio_del_periodo_sin_historia(built):
    _, rows, _ = built
    assert (rows[23]["hist_window_days"], rows[23]["hist_route_flights"], rows[23]["hist_route_delay_rate"]) == (0, 0, None)
    assert (rows[24]["hist_window_days"], rows[24]["hist_route_flights"]) == (1, 1)  # el 1/1 (D-2)


def test_particion_objetivo_y_programacion(built):
    _, rows, _ = built
    assert (rows[TARGET]["split"], rows[21]["split"], rows[22]["split"]) == ("train", "validation", "test")
    assert (rows[TARGET]["label_arrival_delayed_15"], rows[12]["label_arrival_delayed_15"]) == (1, 0)
    assert (rows[22]["scheduled_arrival_hour"], rows[22]["crosses_midnight"]) == (1, True)
    assert (rows[TARGET]["scheduled_departure_hour"], rows[TARGET]["crosses_midnight"]) == (14, False)
    assert rows[TARGET]["route"] == "ATL-LGA"
    assert (rows[TARGET]["day_of_week"], rows[TARGET]["is_weekend"]) == (7, True)  # domingo


def test_feriados_nacionales(built):
    _, rows, _ = built
    # El objetivo es el domingo 15/2: el feriado más cercano es el lunes 16 (Washington's Birthday)
    assert (rows[TARGET]["is_holiday"], rows[TARGET]["days_to_nearest_holiday"]) == (False, 1)
    assert (rows[23]["is_holiday"], rows[23]["days_to_nearest_holiday"]) == (True, 0)  # 1/1
    assert (rows[22]["is_holiday"], rows[22]["days_to_nearest_holiday"]) == (False, 1)  # 10/11, Veterans Day el 11


def test_congestion_incluye_los_que_despues_se_cancelaron(built):
    _, rows, _ = built
    # 14:00 del 15/2 en ATL: el objetivo, el cancelado (14:10), el desviado (14:50) y el sin demora (14:55)
    assert rows[TARGET]["origin_departures_same_hour"] == 4
    # Todo el 15/2 en ATL: esos 4, el de las 08:00 y el de las 03:10
    assert rows[TARGET]["origin_departures_same_day"] == 6


def test_clima_y_categorias_de_gold_a(built):
    _, rows, _ = built
    t = rows[TARGET]
    assert (t["origin_temperature_c"], t["origin_precipitation_mm"], t["origin_wind_gusts_kmh"]) == (1.5, 3.0, 80.0)
    assert (t["origin_precipitation_category"], t["origin_wind_category"]) == ("Moderada", "Fuerte")
    assert (t["origin_has_snow"], t["origin_has_frost"]) == (False, False)


def test_sin_fuga_cambiar_lo_posterior_no_cambia_las_predictoras(spark, built):
    """Se cambia todo lo que se conoce después de la salida (del propio vuelo y de los vuelos de D-1
    en adelante): demoras, tiempos reales, causas y estado final. Ninguna predictora puede cambiar."""
    _, before, _ = built
    outcome = [i for i, name in enumerate(n.split()[0] for n in FLIGHT_SCHEMA.split(", "))
               if name in ml.OUTCOME_COLUMNS - {"is_cancelled", "is_diverted"}]

    def perturb(f):
        if f[1] < date(2015, 2, 14):
            return f
        row = list(f)
        for i in outcome:
            if isinstance(row[i], bool):
                row[i] = not row[i]
            elif isinstance(row[i], int):
                row[i] += 1000
        if f[0] not in (TARGET, 15, 21, 22):  # los demás posteriores: además cambia si se cancelaron
            row[28] = not row[28]
        return tuple(row)

    _, after, _ = build(spark, [perturb(f) for f in FLIGHTS])
    predictors = [c.name for c in ml.dictionary(P) if c.is_predictor]
    assert {k: before[TARGET][k] for k in predictors} == {k: after[TARGET][k] for k in predictors}
    assert after[TARGET]["label_arrival_delayed_15"] == 1  # el objetivo sí sale de la llegada real
