from datetime import date, datetime

from tpi_vuelos.config import load_config
from tpi_vuelos.flights import silver as fs
from tpi_vuelos.tasks.silver_flights import parse_args


# --- horarios -------------------------------------------------------------------

def test_horario_hhmm_sin_ceros_a_la_izquierda():
    assert fs.parse_hhmm("1435") == (14, 35)
    assert fs.parse_hhmm("5") == (0, 5)
    assert fs.parse_hhmm("0") == (0, 0)
    assert fs.parse_hhmm(" 905 ") == (9, 5)


def test_horarios_invalidos():
    for value in ("", None, "abc", "1260", "2401", "2500", "12345", "-5"):
        assert fs.parse_hhmm(value) is None, value


def test_salida_programada_es_fecha_mas_hora_del_reloj():
    assert fs.scheduled_departure_local(date(2015, 7, 1), "1435") == datetime(2015, 7, 1, 14, 35)
    assert fs.scheduled_departure_local(date(2015, 7, 1), "5") == datetime(2015, 7, 1, 0, 5)


def test_2400_es_la_medianoche_del_dia_siguiente():
    assert fs.scheduled_departure_local(date(2015, 12, 31), "2400") == datetime(2016, 1, 1, 0, 0)


def test_salida_invalida_da_none():
    assert fs.scheduled_departure_local(date(2015, 7, 1), "1299") is None


# --- traducción de códigos BTS ----------------------------------------------------

def decide(votes, counts, min_agreement=0.9, min_flights=20):
    return {m.bts_code: m for m in fs.decide_code_map(votes, counts, min_agreement, min_flights)}


def test_codigo_con_evidencia_clara_se_traduce():
    m = decide({"11292": {"DEN": 980, "LAX": 20}}, {"11292": 1200})["11292"]
    assert (m.iata_code, m.status, m.agreement) == ("DEN", "mapped", 0.98)
    assert (m.flights_with_code, m.evidence_flights, m.supporting_flights) == (1200, 1000, 980)


def test_codigo_sin_equivalente_queda_sin_traducir():
    m = decide({}, {"99999": 40})["99999"]
    assert (m.iata_code, m.status) == (None, "no_evidence")


def test_poca_evidencia_no_alcanza():
    assert decide({"10001": {"ABC": 5}}, {"10001": 5})["10001"].status == "insufficient_evidence"


def test_votos_divididos_no_se_traducen():
    m = decide({"10002": {"ABC": 60, "XYZ": 40}}, {"10002": 100})["10002"]
    assert (m.iata_code, m.status) == ("ABC", "low_agreement")


def test_dos_codigos_al_mismo_iata_no_se_traducen():
    out = decide({"10003": {"ABC": 100}, "10004": {"ABC": 100}}, {"10003": 100, "10004": 100})
    assert out["10003"].status == out["10004"].status == "collision"


def test_solo_cuentan_votos_a_codigos_iata():
    m = decide({"10005": {"ABC": 50, "12345": 50}}, {"10005": 100})["10005"]
    assert (m.iata_code, m.status, m.evidence_flights) == ("ABC", "mapped", 50)


def test_empate_se_resuelve_por_codigo_para_ser_reproducible():
    m = decide({"10006": {"XYZ": 50, "ABC": 50}}, {"10006": 100}, min_agreement=0.5)["10006"]
    assert m.iata_code == "ABC"


def test_resumen_por_estado():
    mappings = fs.decide_code_map({"1": {"ABC": 100}}, {"1": 100, "2": 7}, 0.9, 20)
    assert fs.summarize_code_map(mappings) == {"mapped": (1, 100), "no_evidence": (1, 7)}


# --- SQL ------------------------------------------------------------------------

def test_sql_de_votos_usa_los_meses_de_referencia_y_la_firma_del_vuelo():
    sql = fs.code_map_votes_sql("v", [9, 11])
    assert "month IN (9, 11)" in sql
    assert "PARTITION BY airline, flight_number, dep, distance" in sql


def test_sql_de_silver_arma_la_hora_y_marca_cuarentena():
    sql = fs.transform_sql("v", "m", 15)
    assert "CAST(flight_date AS TIMESTAMP_NTZ)" in sql
    assert "arrival_delay >= 15" in sql
    for reason in fs.QUARANTINE_REASONS:
        assert f"'{reason}'" in sql
    for column in fs.INT_COLUMNS.values():
        assert f"AS {column}" in sql


def test_controles_tienen_nombres_unicos_y_severidades_validas():
    names = [c.name for c in fs.CHECKS]
    assert len(names) == len(set(names))
    assert {c.severity for c in fs.CHECKS} <= {"error", "warn"}


def test_comentarios_documentan_la_clave_de_union_con_el_clima():
    assert "weather_ts_local" in fs.COLUMN_COMMENTS["scheduled_departure_hour_local"]


# --- tarea y configuración --------------------------------------------------------

def test_configuracion_de_vuelos():
    f = load_config()["flights"]
    assert (f["silver_table"], f["quarantine_table"], f["code_map_table"]) == (
        "flights", "flights_quarantine", "airport_code_map")
    assert f["delay_threshold_minutes"] == 15
    assert f["code_map_reference_months"] == [9, 11]


def test_argumentos_de_la_tarea():
    a = parse_args([])
    assert (a.catalog, a.start_date, a.end_date, a.batch_id, a.dry_run) == ("", "", "", "", False)
    a = parse_args(["--start-date", "2015-10-01", "--end-date", "2015-10-31", "--dry-run"])
    assert (a.start_date, a.end_date, a.dry_run) == ("2015-10-01", "2015-10-31", True)
