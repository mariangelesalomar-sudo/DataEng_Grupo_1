"""Ejecuta el SQL de silver de vuelos con un Spark local sobre vuelos de ejemplo.

Requiere pyspark y Java. Si no están instalados, estos tests se saltean.
"""

from datetime import date, datetime

import pytest

pytest.importorskip("pyspark")

from tpi_vuelos.flights import silver as fs  # noqa: E402

pytestmark = pytest.mark.spark

COLUMNS = [
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER",
    "ORIGIN_AIRPORT", "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE", "DEPARTURE_TIME",
    "DEPARTURE_DELAY", "TAXI_OUT", "WHEELS_OFF", "SCHEDULED_TIME", "ELAPSED_TIME", "AIR_TIME",
    "DISTANCE", "WHEELS_ON", "TAXI_IN", "SCHEDULED_ARRIVAL", "ARRIVAL_TIME", "ARRIVAL_DELAY",
    "DIVERTED", "CANCELLED", "CANCELLATION_REASON", "AIR_SYSTEM_DELAY", "SECURITY_DELAY",
    "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
    "_source", "_source_file", "_batch_id", "_ingested_at",
]


def flight(month, day, origin, dest, dep="1435", number="100", airline="AA", **kw):
    """Fila de bronze.flights (todo texto) con valores por defecto razonables."""
    row = dict.fromkeys(COLUMNS, None)
    dow = date(2015, int(month), 1).isoweekday() if 1 <= int(month) <= 12 else 1
    row.update(
        YEAR="2015", MONTH=str(month), DAY=str(day), DAY_OF_WEEK=str(dow), AIRLINE=airline,
        FLIGHT_NUMBER=number, TAIL_NUMBER="N123AA", ORIGIN_AIRPORT=origin, DESTINATION_AIRPORT=dest,
        SCHEDULED_DEPARTURE=dep, SCHEDULED_TIME="120", DISTANCE="500", SCHEDULED_ARRIVAL="1635",
        ARRIVAL_TIME="1640", ARRIVAL_DELAY="5", DIVERTED="0", CANCELLED="0",
        _source="F1", _source_file="flights.csv", _batch_id="b1", _ingested_at="2026-12-05 11:42:17",
    )
    row.update(kw)
    return tuple(row[c] for c in COLUMNS)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]").appName("tests-silver-vuelos")
        .config("spark.sql.ansi.enabled", "true")  # como serverless
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture(scope="module")
def silver(spark):
    rows = [
        # Referencia (septiembre y noviembre, con IATA): el vuelo AA 100 de las 14:35 es DEN -> LAX
        flight(9, 1, "DEN", "LAX"), flight(9, 2, "DEN", "LAX"), flight(11, 3, "DEN", "LAX"),
        # Octubre: el mismo vuelo con códigos BTS
        flight(10, 5, "11292", "12892"),
        # Octubre: un código sin equivalente en la referencia
        flight(10, 6, "99999", "12892", number="777", dep="0900"),
        # Horarios sin ceros a la izquierda y 2400
        flight(9, 10, "DEN", "LAX", dep="5", number="200"),
        flight(9, 11, "DEN", "LAX", dep="2400", number="201"),
        # Clave repetida (como AA 803 del 29/8): se conserva el no cancelado
        flight(8, 29, "STT", "SJU", number="803", CANCELLED="1", CANCELLATION_REASON="B",
               ARRIVAL_TIME=None, ARRIVAL_DELAY=None),
        flight(8, 29, "STT", "SJU", number="803"),
        # Objetivo: demora de 20 min -> True; desviado -> null
        flight(9, 12, "DEN", "LAX", number="300", ARRIVAL_DELAY="20"),
        flight(9, 13, "DEN", "LAX", number="301", DIVERTED="1", ARRIVAL_DELAY=None),
        # Fecha inválida
        flight(2, 30, "DEN", "LAX", number="400"),
    ]
    spark.createDataFrame(rows, ", ".join(f"`{c}` string" for c in COLUMNS)).createOrReplaceTempView("bronze_v")
    mappings = fs.build_code_map(spark, "bronze_v", [9, 11], min_agreement=0.9, min_flights=1)
    spark.createDataFrame(
        [(m.bts_code, m.iata_code) for m in mappings if m.status == "mapped"], "bts_code string, iata_code string"
    ).createOrReplaceTempView("map_v")
    out = spark.sql(fs.transform_sql("bronze_v", "map_v", 15)).collect()
    return {"mappings": {m.bts_code: m for m in mappings}, "rows": out}


def find(rows, **where):
    hits = [r for r in rows if all(r[k] == v for k, v in where.items())]
    assert hits, where
    return hits


def test_octubre_se_traduce_con_el_mismo_vuelo_de_septiembre_y_noviembre(silver):
    m = silver["mappings"]
    assert (m["11292"].iata_code, m["11292"].status) == ("DEN", "mapped")
    assert (m["12892"].iata_code, m["12892"].status) == ("LAX", "mapped")
    r = find(silver["rows"], flight_date=date(2015, 10, 5))[0]
    assert (r.origin_airport, r.destination_airport, r.origin_airport_raw) == ("DEN", "LAX", "11292")
    assert r.airport_codes_translated is True and r._quarantine_reason is None


def test_codigo_sin_traduccion_va_a_cuarentena(silver):
    assert silver["mappings"]["99999"].status == "no_evidence"
    r = find(silver["rows"], flight_date=date(2015, 10, 6))[0]
    assert r._quarantine_reason == "untranslated_airport_code"


def test_salida_programada_y_hora_para_el_clima(silver):
    r = find(silver["rows"], flight_date=date(2015, 9, 1))[0]
    assert r.scheduled_departure_local == datetime(2015, 9, 1, 14, 35)
    assert r.scheduled_departure_hour_local == datetime(2015, 9, 1, 14, 0)
    assert r.airport_codes_translated is False


def test_horario_sin_ceros_y_2400(silver):
    assert find(silver["rows"], flight_number=200)[0].scheduled_departure_local == datetime(2015, 9, 10, 0, 5)
    assert find(silver["rows"], flight_number=201)[0].scheduled_departure_local == datetime(2015, 9, 12, 0, 0)


def test_clave_repetida_conserva_el_vuelo_no_cancelado(silver):
    rows = find(silver["rows"], flight_number=803)
    kept = [r for r in rows if r._quarantine_reason is None]
    dup = [r for r in rows if r._quarantine_reason == "duplicate_key"]
    assert len(kept) == 1 and kept[0].is_cancelled is False
    assert len(dup) == 1 and dup[0].is_cancelled is True


def test_variable_objetivo(silver):
    assert find(silver["rows"], flight_number=300)[0].is_arrival_delayed_15 is True
    assert find(silver["rows"], flight_date=date(2015, 9, 1))[0].is_arrival_delayed_15 is False
    assert find(silver["rows"], flight_number=301)[0].is_arrival_delayed_15 is None


def test_fecha_invalida_va_a_cuarentena_sin_romper_con_ansi(silver):
    r = find(silver["rows"], flight_number=400)[0]
    assert r.flight_date is None and r._quarantine_reason == "invalid_date"


def test_flight_id_es_unico_entre_validas(silver):
    ids = [r.flight_id for r in silver["rows"] if r._quarantine_reason is None]
    assert len(ids) == len(set(ids))
