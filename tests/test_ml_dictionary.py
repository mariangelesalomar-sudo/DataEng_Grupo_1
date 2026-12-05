from flights_pipeline.gold.ml_dictionary import DICTIONARY

# Columnas de F1 que se conocen recién durante o después del vuelo (sección 2 de la consigna).
POST_DEPARTURE_SOURCES = {
    "DEPARTURE_TIME", "DEPARTURE_DELAY", "TAXI_OUT", "WHEELS_OFF", "ELAPSED_TIME", "AIR_TIME",
    "WHEELS_ON", "TAXI_IN", "ARRIVAL_TIME", "DIVERTED", "CANCELLED", "CANCELLATION_REASON",
    "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
}


def test_columns_are_unique_and_documented():
    names = [d["column"] for d in DICTIONARY]
    assert len(names) == len(set(names))
    for d in DICTIONARY:
        assert all(d[k] for k in ("column", "data_type", "description", "origin", "availability", "role"))


def test_exactly_one_target():
    assert [d["column"] for d in DICTIONARY if d["role"] == "target"] == ["label_arrival_delayed_15"]


def test_no_feature_comes_from_post_departure_columns():
    for d in DICTIONARY:
        if d["role"] != "feature":
            continue
        if d["origin"].startswith("F1 "):
            assert d["origin"][3:] not in POST_DEPARTURE_SOURCES, d["column"]
