from datetime import date, datetime, timedelta

import pytest

pytest.importorskip("pyspark")

from flights_pipeline.common.quality import Check, evaluate  # noqa: E402
from flights_pipeline.gold import star_schema as star  # noqa: E402
from flights_pipeline.gold.ml_dictionary import DICTIONARY  # noqa: E402
from flights_pipeline.gold.ml_training import assign_split, build_training_frame, history_features  # noqa: E402
from flights_pipeline.silver.flights import transform_flights  # noqa: E402

from .factories import bronze_flight, bronze_flights_df  # noqa: E402

THRESHOLDS = {
    "precipitation_light_max": 2.5, "precipitation_moderate_max": 7.6,
    "wind_calm_max": 20.0, "wind_moderate_max": 40.0,
    "temperature_freezing_max": 0.0, "temperature_cold_max": 10.0, "temperature_mild_max": 25.0,
}
WEATHER_SCHEMA = (
    "airport_code string, weather_date date, weather_hour int, temperature_2m double, precipitation double, "
    "snowfall double, wind_speed_10m double, wind_gusts_10m double, cloud_cover double"
)


def silver_flights(spark, rows):
    return transform_flights(bronze_flights_df(spark, rows)).where("_quarantine_reason IS NULL")


def weather(spark, rows):
    return spark.createDataFrame(rows, WEATHER_SCHEMA)


# ------------------------------------------------------------------ estrella
def test_dim_weather_has_all_combinations_plus_unknown(spark):
    dim = star.build_dim_weather(spark)
    assert dim.count() == 4 * 3 * 4 * 2 + 1
    assert dim.select("weather_key").distinct().count() == dim.count()
    unknown = dim.where(f"weather_key = {star.UNKNOWN_KEY}").collect()[0]
    assert unknown["precipitation_category"] == "Sin dato"


def test_fact_links_every_flight_to_every_dimension(spark):
    flights = silver_flights(spark, [
        bronze_flight(FLIGHT_NUMBER="1"),                           # ATL 14 h, con clima
        bronze_flight(FLIGHT_NUMBER="2", ORIGIN_AIRPORT="XXX"),     # aeropuerto desconocido, sin clima
        bronze_flight(FLIGHT_NUMBER="3", AIRLINE="ZZ", CANCELLED="1"),  # aerolínea desconocida
    ])
    w = weather(spark, [("ATL", date(2015, 1, 1), 14, 15.0, 3.0, 0.0, 45.0, 60.0, 100.0)])
    airlines = spark.createDataFrame([("AA", "American")], "airline_code string, airline_name string")
    airports = spark.createDataFrame(
        [(c, c, "x", "GA", "USA", 1.0, 1.0, True) for c in ("ATL", "ORD")],
        "airport_code string, airport_name string, city string, state string, country string, "
        "latitude double, longitude double, has_coordinates boolean",
    )
    dim_airline = star.build_dim_airline(airlines)
    dim_airport = star.build_dim_airport(airports, w)
    fact = star.build_fact_flights(flights, w, dim_airline, dim_airport, THRESHOLDS)
    dims = {
        "date": star.build_dim_date(spark, "2015-01-01", "2015-01-31", None),
        "airline": dim_airline, "airport": dim_airport, "weather": star.build_dim_weather(spark),
    }
    results = {r.check_name: r for r in evaluate(star._with_fk_flags(fact, dims), "fact", star.FACT_CHECKS)}
    for fk in ("fk_date", "fk_airline", "fk_origin_airport", "fk_destination_airport", "fk_weather"):
        assert results[fk].failed_rows == 0, fk
    assert results["unknown_origin_airport"].failed_rows == 1
    assert results["unknown_airline"].failed_rows == 1

    rows = {r["flight_number"]: r for r in fact.collect()}
    assert rows[1]["weather_key"] != star.UNKNOWN_KEY
    assert rows[1]["precipitation"] == 3.0
    assert rows[2]["weather_key"] == star.UNKNOWN_KEY
    assert rows[3]["is_departure_delayed_15"] is None  # cancelado

    cats = fact.join(dims["weather"], "weather_key").where("flight_number = 1").collect()[0]
    assert (cats["precipitation_category"], cats["wind_category"]) == ("Moderada", "Fuerte")


def test_dim_date_marks_federal_holidays_and_weekdays(spark):
    holidays = spark.createDataFrame(
        [(date(2015, 1, 1), "New Year", True)], "holiday_date date, holiday_name string, is_federal boolean"
    )
    rows = {r["full_date"]: r for r in star.build_dim_date(spark, "2015-01-01", "2015-01-04", holidays).collect()}
    assert rows[date(2015, 1, 1)]["is_holiday"] is True
    assert rows[date(2015, 1, 1)]["day_of_week"] == 4  # jueves
    assert rows[date(2015, 1, 1)]["date_key"] == 20150101
    assert rows[date(2015, 1, 4)]["is_weekend"] is True


# ----------------------------------------------------------------------- ML
def _flights_over_days(spark, delays_by_day):
    """Un vuelo AA ATL->ORD por día; delays_by_day: {día: arrival_delay}."""
    rows = [
        bronze_flight(DAY=str(d), DAY_OF_WEEK=str(date(2015, 1, d).isoweekday()), ARRIVAL_DELAY=str(delay))
        for d, delay in delays_by_day.items()
    ]
    return silver_flights(spark, rows)


def test_history_uses_only_previous_days(spark):
    flights = _flights_over_days(spark, {1: 60, 2: 0, 3: 0, 10: 0})
    hist = {r["flight_date"].day: r for r in history_features(flights, ["airline_code"], "airline", 28).collect()}
    assert hist[1]["airline_delay_rate_28d"] is None       # sin historia
    assert hist[1]["airline_flights_28d"] == 0
    assert hist[2]["airline_delay_rate_28d"] == 1.0        # solo el día 1 (demorado), no el propio día 2
    assert hist[3]["airline_delay_rate_28d"] == 0.5
    assert hist[10]["airline_flights_28d"] == 3


def test_history_window_drops_old_days(spark):
    flights = _flights_over_days(spark, {1: 60, 30: 0})
    hist = {r["flight_date"].day: r for r in history_features(flights, ["airline_code"], "airline", 28).collect()}
    assert hist[30]["airline_flights_28d"] == 0  # el día 1 está a 29 días: fuera de la ventana


def test_training_population_and_no_leakage(spark):
    flights = silver_flights(spark, [
        bronze_flight(FLIGHT_NUMBER="1"),
        bronze_flight(FLIGHT_NUMBER="2", CANCELLED="1", ARRIVAL_DELAY=None),
        bronze_flight(FLIGHT_NUMBER="3", DIVERTED="1", ARRIVAL_DELAY=None),
        bronze_flight(FLIGHT_NUMBER="4", SCHEDULED_DEPARTURE="0800"),  # sin clima a esa hora
    ])
    w = weather(spark, [("ATL", date(2015, 1, 1), 14, 15.0, 0.0, 0.0, 10.0, 15.0, 20.0)])
    training, excluded = build_training_frame(flights, flights, w, None, 28, "2015-09-01", "2015-11-01")

    assert training.count() == 1
    reasons = {r["_exclusion_reason"] for r in excluded.collect()}
    assert reasons == {"cancelled", "diverted", "no_weather_at_origin"}

    documented = [d["column"] for d in DICTIONARY]
    assert training.columns == documented
    forbidden = {"departure_delay", "arrival_delay", "taxi_out", "wheels_off", "air_time", "elapsed_time",
                 "is_cancelled", "is_diverted", "weather_delay", "late_aircraft_delay"}
    assert not forbidden & set(training.columns)


def test_temporal_split(spark):
    df = spark.createDataFrame([(date(2015, 8, 31),), (date(2015, 9, 1),), (date(2015, 11, 1),)], "flight_date date")
    out = {r["flight_date"]: r["split"] for r in assign_split(df, "2015-09-01", "2015-11-01").collect()}
    assert out == {date(2015, 8, 31): "train", date(2015, 9, 1): "validation", date(2015, 11, 1): "test"}


# ------------------------------------------------------------------ calidad
def test_quality_evaluate_counts_failures_and_duplicates(spark):
    df = spark.createDataFrame([(1, 5), (1, -1), (2, 3)], "id int, v int")
    results = {r.check_name: r for r in evaluate(df, "t", [Check("v_positive", "v <= 0")], unique_key=["id"])}
    assert results["v_positive"].failed_rows == 1
    assert results["unique(id)"].failed_rows == 1
    assert results["v_positive"].total_rows == 3
