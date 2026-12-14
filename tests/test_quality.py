from tpi_vuelos import quality as q

CHECKS = (q.Check("a_error", "x < 0"), q.Check("b_aviso", "y IS NULL", "warn"))


def test_sin_fallas_no_bloquea():
    results = q.results_from_counts(CHECKS, {}, 10)
    assert all(r.passed for r in results) and q.blocking_failures(results) == []


def test_solo_bloquean_los_de_error():
    results = q.results_from_counts(CHECKS, {"a_error": 1, "b_aviso": 3}, 10)
    assert [r.check_name for r in q.blocking_failures(results)] == ["a_error"]


def test_raise_if_blocking_nombra_el_control_y_la_tabla_de_resultados():
    results = q.results_from_counts(CHECKS, {"a_error": 2}, 10)
    try:
        q.raise_if_blocking(results, "silver.x", "silver.dq_results")
    except RuntimeError as e:
        assert "a_error=2" in str(e) and "silver.dq_results" in str(e)
    else:
        raise AssertionError("debió frenar")


def test_raise_if_blocking_no_frena_por_avisos():
    q.raise_if_blocking(q.results_from_counts(CHECKS, {"b_aviso": 5}, 10), "silver.x", "silver.dq")
