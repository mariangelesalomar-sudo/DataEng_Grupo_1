from datetime import date, datetime

import pytest

pytest.importorskip("pyspark")

from flights_pipeline.silver.flights import transform_flights  # noqa: E402
from flights_pipeline.silver.holidays import transform_holidays  # noqa: E402
from flights_pipeline.silver.reference import transform_airports  # noqa: E402
from flights_pipeline.silver.weather import transform_weather  # noqa: E402

from .factories import bronze_flight, bronze_flights_df, bronze_weather_df, weather_json  # noqa: E402

VARS = ["temperature_2m", "precipitation", "snowfall", "wind_speed_10m", "wind_gusts_10m", "cloud_cover"]


def _by_number(df):
    return {r["flight_number"]: r for r in df.collect()}


def test_flight_is_typed_and_flagged(spark):
    out = transform_flights(bronze_flights_df(spark, [bronze_flight()])).collect()[0]
    assert out["flight_date"] == date(2015, 1, 1)
    assert out["scheduled_departure_hhmm"] == 1435
    assert out["scheduled_departure_hour"] == 14
    assert out["scheduled_departure_minute_of_day"] == 14 * 60 + 35
    assert out["arrival_delay"] == 20
    assert out["is_arrival_delayed_15"] is True
    assert out["is_cancelled"] is False
    assert out["_quarantine_reason"] is None


def test_early_morning_and_midnight_hours(spark):
    rows = [
        bronze_flight(FLIGHT_NUMBER="1", SCHEDULED_DEPARTURE="0005"),
        bronze_flight(FLIGHT_NUMBER="2", SCHEDULED_DEPARTURE="2400"),
    ]
    out = _by_number(transform_flights(bronze_flights_df(spark, rows)))
    assert out[1]["scheduled_departure_hour"] == 0
    assert out[2]["scheduled_departure_hour"] == 0


def test_cancelled_and_diverted_have_no_target(spark):
    rows = [
        bronze_flight(FLIGHT_NUMBER="1", CANCELLED="1", CANCELLATION_REASON="B", ARRIVAL_DELAY=None),
        bronze_flight(FLIGHT_NUMBER="2", DIVERTED="1", ARRIVAL_DELAY=None),
        bronze_flight(FLIGHT_NUMBER="3", ARRIVAL_DELAY="14"),
        bronze_flight(FLIGHT_NUMBER="4", ARRIVAL_DELAY="15"),
    ]
    out = _by_number(transform_flights(bronze_flights_df(spark, rows)))
    assert out[1]["is_arrival_delayed_15"] is None and out[1]["is_cancelled"] is True
    assert out[2]["is_arrival_delayed_15"] is None and out[2]["is_diverted"] is True
    assert out[3]["is_arrival_delayed_15"] is False
    assert out[4]["is_arrival_delayed_15"] is True


def test_numeric_airport_codes_go_to_quarantine(spark):
    # Octubre 2015 trae IDs numéricos de BTS en vez de códigos IATA.
    rows = [bronze_flight(MONTH="10", DAY="1", ORIGIN_AIRPORT="10397")]
    out = transform_flights(bronze_flights_df(spark, rows)).collect()[0]
    assert out["_quarantine_reason"] == "non_iata_airport_code"


def test_garbage_values_do_not_break_under_ansi(spark):
    rows = [bronze_flight(DISTANCE="abc", MONTH="13")]
    out = transform_flights(bronze_flights_df(spark, rows)).collect()[0]
    assert out["distance"] is None
    assert out["_quarantine_reason"] == "invalid_date"


def test_duplicates_keep_latest_ingestion(spark):
    rows = [
        bronze_flight(ARRIVAL_DELAY="1", _ingested_at=datetime(2026, 1, 1)),
        bronze_flight(ARRIVAL_DELAY="99", _ingested_at=datetime(2026, 1, 2)),
    ]
    out = transform_flights(bronze_flights_df(spark, rows)).collect()
    assert len(out) == 1
    assert out[0]["arrival_delay"] == 99


def test_flight_id_is_deterministic(spark):
    a = transform_flights(bronze_flights_df(spark, [bronze_flight()])).collect()[0]["flight_id"]
    b = transform_flights(bronze_flights_df(spark, [bronze_flight(ARRIVAL_DELAY="0")])).collect()[0]["flight_id"]
    assert a == b


def test_airports_types_and_missing_coordinates(spark):
    df = spark.createDataFrame(
        [(" atl ", "Hartsfield", "Atlanta", "GA", "USA", "33.64", "-84.43", datetime(2026, 1, 1)),
         ("ECP", "Panama City", "Panama City", "FL", "USA", None, None, datetime(2026, 1, 1))],
        "IATA_CODE string, AIRPORT string, CITY string, STATE string, COUNTRY string, "
        "LATITUDE string, LONGITUDE string, _ingested_at timestamp",
    )
    out = {r["airport_code"]: r for r in transform_airports(df).collect()}
    assert out["ATL"]["latitude"] == pytest.approx(33.64)
    assert out["ATL"]["has_coordinates"] is True
    assert out["ECP"]["has_coordinates"] is False


def test_weather_json_is_exploded_to_hourly_rows(spark):
    payload = weather_json(
        ["2015-01-01T00:00", "2015-01-01T01:00", "2015-01-01T14:00"],
        temperature_2m=[1.0, 2.0, 15.5], precipitation=[0.0, 0.4, 3.1], snowfall=[0.0, 0.0, 0.0],
        wind_speed_10m=[5.0, 6.0, 25.0], wind_gusts_10m=[9.0, 10.0, 41.0], cloud_cover=[10, 50, 100],
    )
    df = transform_weather(bronze_weather_df(spark, [("ATL", payload, datetime(2026, 1, 1))]), VARS)
    rows = {r["weather_hour"]: r for r in df.collect()}
    assert sorted(rows) == [0, 1, 14]
    assert rows[14]["temperature_2m"] == 15.5
    assert rows[14]["precipitation"] == 3.1
    assert rows[14]["weather_date"] == date(2015, 1, 1)
    assert rows[1]["cloud_cover"] == 50
    assert rows[0]["timezone"] == "America/New_York"


def test_weather_reloaded_month_keeps_latest(spark):
    old = weather_json(["2015-01-01T00:00"], temperature_2m=[1.0], precipitation=[0.0], snowfall=[0.0],
                       wind_speed_10m=[1.0], wind_gusts_10m=[1.0], cloud_cover=[0])
    new = weather_json(["2015-01-01T00:00"], temperature_2m=[9.0], precipitation=[0.0], snowfall=[0.0],
                       wind_speed_10m=[1.0], wind_gusts_10m=[1.0], cloud_cover=[0])
    bronze = bronze_weather_df(spark, [("ATL", old, datetime(2026, 1, 1)), ("ATL", new, datetime(2026, 1, 2))])
    out = transform_weather(bronze, VARS).collect()
    assert len(out) == 1 and out[0]["temperature_2m"] == 9.0


def test_holidays_one_row_per_date_federal_first(spark):
    payload = (
        '[{"date":"2015-01-01","localName":"New Year\'s Day","name":"New Year\'s Day","global":true,'
        '"counties":null,"types":["Public"]},'
        '{"date":"2015-04-03","localName":"Good Friday","name":"Good Friday","global":false,'
        '"counties":["US-CT"],"types":["Public"]}]'
    )
    df = spark.createDataFrame([(2015, payload)], "year int, response_json string")
    out = {r["holiday_date"]: r for r in transform_holidays(df).collect()}
    assert out[date(2015, 1, 1)]["is_federal"] is True
    assert out[date(2015, 4, 3)]["is_federal"] is False
