"""Constructores de DataFrames de prueba con la forma de las tablas Bronze/Silver."""

from __future__ import annotations

import json
from datetime import datetime

from flights_pipeline.silver.flights import INT_COLUMNS

BRONZE_FLIGHT_COLUMNS = [
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER",
    "ORIGIN_AIRPORT", "DESTINATION_AIRPORT", *[c for c in INT_COLUMNS if c != "FLIGHT_NUMBER"],
    "DIVERTED", "CANCELLED", "CANCELLATION_REASON", "_source_file", "_ingested_at", "_batch_id",
]


def bronze_flight(**overrides) -> dict:
    row = {c: None for c in BRONZE_FLIGHT_COLUMNS}
    row.update(
        YEAR="2015", MONTH="1", DAY="1", DAY_OF_WEEK="4", AIRLINE="AA", FLIGHT_NUMBER="100",
        TAIL_NUMBER="N1", ORIGIN_AIRPORT="ATL", DESTINATION_AIRPORT="ORD",
        SCHEDULED_DEPARTURE="1435", SCHEDULED_ARRIVAL="1610", SCHEDULED_TIME="155", DISTANCE="606",
        DEPARTURE_TIME="1440", DEPARTURE_DELAY="5", ARRIVAL_TIME="1630", ARRIVAL_DELAY="20",
        DIVERTED="0", CANCELLED="0", _source_file="flights.csv",
        _ingested_at=datetime(2026, 1, 1), _batch_id="b1",
    )
    row.update(overrides)
    return row


def bronze_flights_df(spark, rows):
    schema = ", ".join(
        f"`{c}` timestamp" if c == "_ingested_at" else f"`{c}` string" for c in BRONZE_FLIGHT_COLUMNS
    )
    return spark.createDataFrame([tuple(r[c] for c in BRONZE_FLIGHT_COLUMNS) for r in rows], schema)


def weather_json(times, **values) -> str:
    hourly = {"time": times, **values}
    return json.dumps(
        {"latitude": 33.6, "longitude": -84.4, "elevation": 300.0, "utc_offset_seconds": -18000,
         "timezone": "America/New_York", "hourly": hourly}
    )


def bronze_weather_df(spark, rows):
    return spark.createDataFrame(
        rows, "airport_code string, response_json string, _ingested_at timestamp"
    )
