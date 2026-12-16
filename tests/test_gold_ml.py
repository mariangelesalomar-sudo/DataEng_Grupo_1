from datetime import date

import pytest

from tpi_vuelos.config import REPO_ROOT, load_config
from tpi_vuelos.gold import ml_training as ml
from tpi_vuelos.gold.star import WeatherThresholds
from tpi_vuelos.tasks.gold_ml_training import ml_tables, parse_args

CFG = load_config()
P = ml.MlParams.from_config(CFG)
T = WeatherThresholds.from_config(CFG["gold"])
COLUMNS = ml.dictionary(P)
ANNEX = REPO_ROOT / "docs" / "gold_b_diccionario.md"


# --- parámetros -----------------------------------------------------------------------

def test_parametros_de_config():
    assert (P.train_end, P.validation_end) == (date(2015, 8, 31), date(2015, 10, 31))
    assert (P.history_from_days, P.history_to_days, P.window_days) == (30, 2, 29)
    assert (P.top_n, P.delay_threshold) == (50, 15)


@pytest.mark.parametrize("changes", [
    {"history_to_days": 1},                                       # D-1 puede seguir en el aire
    {"history_to_days": 0},
    {"history_from_days": 1, "history_to_days": 2},
    {"train_end": date(2015, 10, 31)},                            # train no termina antes que validation
    {"top_n": 0},
])
def test_parametros_invalidos_fallan(changes):
    base = dict(train_end=P.train_end, validation_end=P.validation_end, history_from_days=30,
                history_to_days=2, top_n=50, delay_threshold=15)
    with pytest.raises(ValueError):
        ml.MlParams(**{**base, **changes})


@pytest.mark.parametrize("day, expected", [
    (date(2015, 1, 1), "train"), (date(2015, 8, 31), "train"), (date(2015, 9, 1), "validation"),
    (date(2015, 10, 31), "validation"), (date(2015, 11, 1), "test"), (date(2015, 12, 31), "test"),
])
def test_particion_temporal_en_los_bordes(day, expected):
    assert ml.split_for(day, P) == expected


def test_ventana_de_historial_termina_dos_dias_antes():
    assert ml.history_window(date(2015, 2, 15), P) == (date(2015, 1, 16), date(2015, 2, 13))


@pytest.mark.parametrize("day, expected", [
    (date(2015, 1, 1), 0), (date(2015, 1, 2), 0), (date(2015, 1, 3), 1),
    (date(2015, 1, 30), 28), (date(2015, 1, 31), 29), (date(2015, 7, 1), 29),
])
def test_dias_de_ventana_con_datos(day, expected):
    assert ml.history_window_days(day, date(2015, 1, 1), P) == expected


# --- diccionario: la fuente única de la documentación -----------------------------------

def test_diccionario_sin_nombres_repetidos_y_con_roles_validos():
    names = [c.name for c in COLUMNS]
    assert len(names) == len(set(names))
    assert {c.role for c in COLUMNS} <= set(ml.ROLES)
    assert [c.name for c in COLUMNS if c.role == "objetivo"] == ["label_arrival_delayed_15"]
    assert [c.name for c in COLUMNS if c.role == "particion"] == ["split"]


def test_ninguna_columna_describe_la_operacion_real():
    """Regla que no se negocia: nada de la operación real, el estado final ni las causas."""
    assert not {c.name for c in COLUMNS} & ml.OUTCOME_COLUMNS


def test_predictoras_disponibles_antes_de_la_salida():
    for c in COLUMNS:
        assert c.available_at.startswith("Antes de la salida") == c.is_predictor, c.name


def test_cada_columna_tiene_tipo_descripcion_origen_y_disponibilidad():
    types = {"bigint", "int", "double", "string", "boolean", "date", "timestamp", "timestamp_ntz"}
    for c in COLUMNS:
        assert c.data_type in types, c.name
        assert c.description and c.source and c.available_at and c.group, c.name


def test_grupos_de_predictoras_que_pide_la_consigna():
    groups = {c.group for c in COLUMNS if c.is_predictor}
    assert {"Calendario", "Ruta y programación", "Clima en el origen", "Historial"} <= groups


def test_el_clima_completo_cubre_las_seis_variables():
    names = {c.name for c in COLUMNS}
    assert set(ml.WEATHER_COLUMNS) <= names
    assert "clima_completo" in {c.name for c in ml.TRAINING_CHECKS}


def test_schema_problems_detecta_diferencias():
    cols = ml.dictionary(P)
    fields = [(c.name, c.data_type) for c in cols]
    assert ml.schema_problems(fields, cols) == []
    assert any("no en el diccionario" in s for s in ml.schema_problems(fields + [("departure_delay", "int")], cols))
    assert any("no en la tabla" in s for s in ml.schema_problems(fields[:-1], cols))
    assert any("tipo" in s for s in ml.schema_problems([(n, "string") for n, _ in fields], cols))
    assert any("orden" in s for s in ml.schema_problems(list(reversed(fields)), cols))


def test_anexo_del_informe_al_dia():
    """docs/gold_b_diccionario.md se genera del código; si cambia el diccionario, hay que regenerarlo.

    PYTHONPATH=src python -c "from tpi_vuelos.config import load_config; from tpi_vuelos.gold import
    ml_training as ml; print(ml.dictionary_markdown(ml.MlParams.from_config(load_config())), end='')"
    > docs/gold_b_diccionario.md
    """
    assert ANNEX.read_text(encoding="utf-8") == ml.dictionary_markdown(P)


# --- SQL ------------------------------------------------------------------------------

def _sql():
    return ml.training_sql(scope_view="scope", flights="f", holiday_calendar="hc_view", start=date(2015, 3, 1),
                           end=date(2015, 3, 31), data_start=date(2015, 1, 1), p=P, thresholds=T, batch_id="b'1")


def test_el_vuelo_solo_aporta_su_demora_como_objetivo():
    sql = _sql()
    assert sql.count("pop.arrival_delay") == 1  # solo en label_arrival_delayed_15
    assert "AS label_arrival_delayed_15" in sql.split("pop.arrival_delay", 1)[1].split("\n", 1)[0]
    for column in ml.OUTCOME_COLUMNS - {"arrival_delay"}:
        assert f"pop.{column}" not in sql, column


def test_historial_con_ventana_por_dias_de_d30_a_d2():
    sql = _sql()
    assert sql.count("RANGE BETWEEN 30 PRECEDING AND 2 PRECEDING") == len(ml.HISTORY_KEYS)
    assert "BETWEEN DATE'2015-01-30' AND DATE'2015-03-31'" in sql  # historia desde D-30 del inicio
    assert "NOT is_cancelled AND NOT is_diverted AND arrival_delay IS NOT NULL" in sql


def test_feriados_por_la_fecha_del_vuelo():
    sql = _sql()
    assert "LEFT JOIN hc_view hc ON hc.calendar_date = pop.flight_date" in sql
    assert {"is_holiday", "days_to_nearest_holiday"} <= {c.name for c in COLUMNS if c.group == "Calendario"}
    assert "feriados_completos" in {c.name for c in ml.TRAINING_CHECKS}


def test_lote_escapado_en_el_sql():
    assert "'b\\'1' AS _batch_id" in _sql()


def test_motivos_de_exclusion_en_orden():
    sql = ml.scope_sql(flights="f", weather_hourly="w", weather_airports="wa",
                       start=date(2015, 1, 1), end=date(2015, 1, 31), p=P)
    positions = [sql.index(f"'{reason}'") for reason, _ in ml.EXCLUSION_REASONS]
    assert positions == sorted(positions)
    assert "wa.rank <= 50" in sql


# --- registro de exclusiones -------------------------------------------------------------

def test_embudo_cuadra():
    counts = {None: 70, "cancelado": 10, "desviado": 5, "origen_sin_clima": 15}
    rows = ml.funnel(100, counts, {"untranslated_airport_code": 3}, P)
    assert [r.kind for r in rows] == (["cuarentena_silver", "entrada"] + ["excluida"] * len(ml.EXCLUSION_REASONS)
                                      + ["incluida"])
    assert rows[-1].rows == 70
    assert {r.reason: r.rows for r in rows}["sin_clima_en_la_hora"] == 0  # los motivos en 0 también se informan
    assert "50 aeropuertos" in {r.reason: r.description for r in rows}["origen_sin_clima"]
    assert ml.funnel_result(rows).passed
    assert not ml.funnel_result(ml.funnel(101, counts, {}, P)).passed


def test_filas_igual_a_poblacion():
    assert ml.rows_match_result(10, 10).passed
    assert ml.rows_match_result(11, 10).failed_rows == 1


def test_controles_con_nombres_unicos():
    names = [c.name for c in ml.TRAINING_CHECKS]
    assert len(names) == len(set(names))
    assert {c.severity for c in ml.TRAINING_CHECKS} <= {"error", "warn"}


# --- configuración y tarea ---------------------------------------------------------------

def test_tablas_y_argumentos():
    t = ml_tables(load_config(overrides={"environment.catalog": "otro"}))
    assert t.training == "otro.gold.ml_flight_delay_training"
    assert t.dictionary == "otro.gold.ml_flight_delay_training_dictionary"
    assert t.exclusions == "otro.gold.ml_flight_delay_training_exclusions"
    a = parse_args(["--dry-run", "--start-date", "2015-10-01"])
    assert (a.catalog, a.start_date, a.end_date, a.batch_id, a.dry_run) == ("", "2015-10-01", "", "", True)
