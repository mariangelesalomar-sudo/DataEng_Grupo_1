"""Arma silver de referencia y la estrella de Gold A con un Spark local sobre datos de ejemplo.

build_star corre en modo dry-run (no escribe tablas) y deja las vistas _fact y _dim_* para
inspeccionarlas. Requiere pyspark y Java (no el de Databricks Connect); si no se puede levantar
un Spark local, se saltea (ver tests/conftest.py).
"""

from datetime import date, datetime

import pytest

pytest.importorskip("pyspark")

from tpi_vuelos.config import load_config  # noqa: E402
from tpi_vuelos.flights import reference as fr  # noqa: E402
from tpi_vuelos.gold import queries as gq  # noqa: E402
from tpi_vuelos.gold import star as gs  # noqa: E402
from tpi_vuelos.weather.airports import parse_overrides  # noqa: E402

pytestmark = pytest.mark.spark

T = gs.WeatherThresholds.from_config(load_config()["gold"])
LINEAGE = ("b1", "2026-12-05 11:42:17")

FLIGHT_SCHEMA = (
    "flight_id long, flight_date date, airline_code string, flight_number int, tail_number string, "
    "origin_airport string, destination_airport string, scheduled_departure_local timestamp_ntz, "
    "scheduled_departure_hour_local timestamp_ntz, scheduled_arrival_hhmm int, distance int, "
    "scheduled_time int, elapsed_time int, air_time int, taxi_out int, taxi_in int, departure_delay int, "
    "arrival_delay int, air_system_delay int, security_delay int, airline_delay int, "
    "late_aircraft_delay int, weather_delay int, is_cancelled boolean, is_diverted boolean, "
    "cancellation_reason string, is_arrival_delayed_15 boolean"
)


def flight(fid, day, origin, dest, hour=14, airline="AA", dep_delay=0, arr_delay=5, cancelled=False,
           diverted=False, reason=None):
    dep = datetime(2015, 1, day, hour, 35)
    completed = not cancelled and not diverted
    return (
        fid, date(2015, 1, day), airline, 100 + fid, "N1", origin, dest, dep, dep.replace(minute=0), 1635,
        500, 120, 120 if completed else None, 100 if completed else None, 10, 5,
        None if cancelled else dep_delay, arr_delay if completed else None,
        None, None, None, None, None, cancelled, diverted, reason,
        (arr_delay >= 15) if completed else None,
    )


@pytest.fixture(scope="module")
def star(spark, us_holidays):
    # Bronze de referencia (texto) -> silver.airlines / silver.airports con el SQL real
    spark.createDataFrame(
        [("AA", "American Airlines Inc.", *LINEAGE), ("DL", "Delta Air Lines Inc.", *LINEAGE)],
        "IATA_CODE string, AIRLINE string, _batch_id string, _ingested_at string",
    ).createOrReplaceTempView("bronze_airlines")
    spark.createDataFrame(
        [("ATL", "Hartsfield", "Atlanta", "GA", "USA", "33.64", "-84.43", *LINEAGE),
         ("LGA", "LaGuardia", "New York", "NY", "USA", "40.77", "-73.87", *LINEAGE),
         ("ECP", "Panama City", "Panama City", "FL", "USA", "", "", *LINEAGE)],
        "IATA_CODE string, AIRPORT string, CITY string, STATE string, COUNTRY string, LATITUDE string, "
        "LONGITUDE string, _batch_id string, _ingested_at string",
    ).createOrReplaceTempView("bronze_airports")
    spark.createDataFrame(
        fr.override_rows(parse_overrides(load_config()["airport_coordinate_overrides"])),
        "iata_code string, latitude double, longitude double, source string",
    ).createOrReplaceTempView("overrides")
    spark.sql(fr.airlines_sql("bronze_airlines")).createOrReplaceTempView("silver_airlines")
    spark.sql(fr.airports_sql("bronze_airports", "overrides")).createOrReplaceTempView("silver_airports")

    # ATL tiene clima (rank 1); LGA no está en el top (rank 2 con top_n = 1)
    spark.createDataFrame([(1, "ATL"), (2, "LGA")], "rank int, iata_code string").createOrReplaceTempView("wa")
    spark.createDataFrame(
        [("ATL", datetime(2015, 1, 1, 14), 3.0, 0.0, 15.0, 80.0, 1.5),  # lluvia moderada, ráfagas fuertes
         ("ATL", datetime(2015, 1, 2, 14), 0.0, 0.5, 10.0, 20.0, -2.0)],  # sin lluvia, nieve, helada
        "iata_code string, weather_ts_local timestamp_ntz, precipitation double, snowfall double, "
        "wind_speed_10m double, wind_gusts_10m double, temperature_2m double",
    ).createOrReplaceTempView("wh")

    spark.createDataFrame(
        [
            flight(1, 1, "ATL", "LGA", arr_delay=30),          # clima conocido, demorado
            flight(2, 2, "ATL", "LGA", arr_delay=0),           # clima conocido, a horario
            flight(3, 3, "ATL", "LGA", hour=9),                # ATL sin la hora en weather_hourly
            flight(4, 1, "LGA", "ATL", cancelled=True, reason="B"),  # origen fuera del top: Sin dato
            flight(5, 1, "LGA", "ZZZ", diverted=True),         # destino desconocido
            flight(6, 2, "ATL", "LGA", airline="XX"),          # aerolínea desconocida
        ],
        FLIGHT_SCHEMA,
    ).createOrReplaceTempView("silver_flights")

    results = gs.build_star(
        spark, flights="silver_flights", airlines="silver_airlines", airports="silver_airports",
        weather_hourly="wh", weather_airports="wa", holidays=us_holidays, holiday_country="US",
        target=gs.StarTables("g.fact", "g.dim_date", "g.dim_airline", "g.dim_airport", "g.dim_weather"),
        dq_table="dq", start=date(2015, 1, 1), end=date(2015, 1, 31), batch_id="b1", top_n=1,
        delay_threshold=15, thresholds=T, dry_run=True,
    )
    fact = {r.flight_id: r for r in spark.table("_fact").collect()}
    weather = {r.weather_key: r for r in spark.table("_dim_weather").collect()}
    dates = {r.date_key: r for r in spark.table("_dim_date").collect()}
    return {"results": {r.check_name: r for r in results}, "fact": fact, "weather": weather, "dates": dates}


def test_silver_de_referencia_completa_coordenadas_faltantes(spark, star):
    ecp = spark.sql("SELECT * FROM silver_airports WHERE iata_code = 'ECP'").collect()[0]
    assert ecp.latitude == pytest.approx(30.357106) and ecp.coordinates_source.startswith("https://")
    atl = spark.sql("SELECT * FROM silver_airports WHERE iata_code = 'ATL'").collect()[0]
    assert atl.coordinates_source == "airports.csv"


def test_una_fila_por_vuelo_incluidos_cancelados_y_desviados(star):
    assert set(star["fact"]) == {1, 2, 3, 4, 5, 6}
    assert star["fact"][4].is_cancelled and star["fact"][5].is_diverted
    assert star["results"]["filas_igual_a_silver"].passed


def test_integridad_referencial_sin_claves_colgadas(star):
    for name in ("fecha_en_dim_date", "aerolinea_en_dim_airline", "origen_en_dim_airport",
                 "destino_en_dim_airport", "clima_en_dim_weather", "clave_unica(flight_id)"):
        assert star["results"][name].passed, name


def test_clima_del_origen_a_la_hora_de_salida(star):
    w1 = star["weather"][star["fact"][1].weather_key]
    assert (w1.precipitation_category, w1.wind_category, w1.has_snow, w1.has_frost) == (
        "Moderada", "Fuerte", False, False)
    w2 = star["weather"][star["fact"][2].weather_key]
    assert (w2.precipitation_category, w2.has_snow, w2.has_frost) == ("Sin lluvia", True, True)


def test_vuelos_sin_clima_van_a_sin_dato(star):
    assert star["fact"][4].weather_key == gs.UNKNOWN_KEY  # origen fuera del top
    assert star["fact"][3].weather_key == gs.UNKNOWN_KEY  # hora faltante en weather_hourly
    assert star["weather"][gs.UNKNOWN_KEY].precipitation_category == gs.NO_DATA
    # Solo el vuelo 3 cuenta como aviso: su origen tiene clima pero falta la hora
    assert star["results"]["origen_con_clima_sin_dato"].failed_rows == 1


def test_desconocidos_apuntan_a_menos_uno_y_se_avisan(star):
    assert star["fact"][6].airline_key == gs.UNKNOWN_KEY
    assert star["fact"][5].destination_airport_key == gs.UNKNOWN_KEY
    assert star["results"]["aerolinea_desconocida"].failed_rows == 1
    assert star["results"]["aeropuerto_desconocido"].failed_rows == 1


def test_claves_estables_entre_corridas(spark, star):
    again = spark.sql(gs.dim_airline_sql("silver_airlines")).collect()
    keys = {r.airline_code: r.airline_key for r in again}
    assert star["fact"][1].airline_key == keys["AA"]
    assert star["fact"][1].date_key == 20150101


def test_dim_date_con_feriados_nacionales(star):
    d = star["dates"]
    assert len(d) == 365 and star["results"]["feriados_nacionales_de_todos_los_anios"].passed
    assert (d[20150101].is_holiday, d[20150101].holiday_name, d[20150101].days_to_nearest_holiday) == (
        True, "New Year's Day", 0)
    assert (d[20150212].is_holiday, d[20150212].days_to_nearest_holiday) == (False, 4)  # estatal: no cuenta
    assert (d[20151231].is_holiday, d[20151231].days_to_nearest_holiday) == (False, 1)  # Año Nuevo 2016


def test_indicadores_de_puntualidad(star):
    f = star["fact"]
    assert f[1].is_arrival_delayed_15 is True and f[2].is_arrival_delayed_15 is False
    assert f[4].is_arrival_delayed_15 is None and f[4].is_departure_delayed_15 is None
    assert f[4].cancellation_reason_desc == "Clima"
    assert f[1].is_completed and not f[4].is_completed and not f[5].is_completed


def test_categorias_en_sql_coinciden_con_python(spark):
    values = [0.0, 0.05, 0.1, 2.49, 2.5, 7.6, 7.61, 20.0, 38.9, 39.0, 55.0, None]
    gusts = [None, 30.0, 73.9, 74.0, 100.0]
    spark.createDataFrame([(v, g) for v in values for g in gusts], "v double, g double").createOrReplaceTempView("vals")
    rows = spark.sql(
        f"SELECT v, g, {gs.precipitation_category_sql('v', T)} AS p, {gs.wind_category_sql('v', 'g', T)} AS w FROM vals"
    ).collect()
    for r in rows:
        assert r.p == gs.precipitation_category(r.v, T), r.v
        assert r.w == gs.wind_category(r.v, r.g, T), (r.v, r.g)


def test_todas_las_columnas_de_hechos_estan_documentadas(spark, star):
    assert set(spark.table("_fact").columns) <= set(gs.FACT_COLUMNS)
    assert set(spark.table("_dim_weather").columns) <= set(gs.DIM_WEATHER_COLUMNS)
    assert set(spark.table("_dim_airport").columns) <= set(gs.DIM_AIRPORT_COLUMNS)
    assert set(spark.table("_dim_date").columns) <= set(gs.DIM_DATE_COLUMNS)


def test_las_tres_consultas_corren_sobre_la_estrella(spark, star):
    names = {"fact_flights": "_fact", "dim_date": "_dim_date", "dim_airline": "_dim_airline",
             "dim_airport": "_dim_airport", "dim_weather": "_dim_weather"}
    out = gq.run_queries(spark, names, save=False)
    q1 = {(r.airline_code, r.month): r for r in out["q1_arrival_delay_rate_by_airline_month"]}
    # AA en enero: vuelos completados 1, 2 y 3 (4 cancelado, 5 desviado); solo el 1 llegó demorado
    assert (q1[("AA", 1)].completed_flights, q1[("AA", 1)].delayed_flights) == (3, 1)
    q2 = out["q2_departure_delay_by_weather_top10"]
    assert {r.precipitation_category for r in q2} == {"Moderada", "Sin lluvia"}
    assert out["q3_top10_routes_arrival_delay"] == []  # ninguna ruta de ejemplo llega a 1.000 vuelos
