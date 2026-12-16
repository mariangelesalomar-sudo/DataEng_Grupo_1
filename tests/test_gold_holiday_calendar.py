"""Calendario de feriados nacionales que comparten dim_date (Gold A) y Gold B (D37).

Los tests de SQL corren con un Spark local sobre us_holidays (tests/conftest.py); si no se puede
levantar, se saltean.
"""

from datetime import date

import pytest

from tpi_vuelos.gold import holiday_calendar as hc

YEAR = (date(2015, 1, 1), date(2015, 12, 31))


def test_hacen_falta_un_anio_antes_y_uno_despues():
    assert list(hc.required_years(*YEAR)) == [2014, 2015, 2016]
    assert list(hc.required_years(date(2015, 10, 1), date(2016, 3, 31))) == [2014, 2015, 2016, 2017]


def test_cobertura_bloquea_si_falta_un_anio():
    assert hc.coverage_result([2014, 2015, 2016], *YEAR).passed
    r = hc.coverage_result([2015], *YEAR)
    assert (r.severity, r.failed_rows, r.total_rows) == ("error", 2, 3)


def test_solo_feriados_nacionales_del_pais():
    sql = hc.holiday_calendar_sql("s.holidays", "US", *YEAR)
    assert "country_code = 'US' AND is_national" in sql
    assert "DATE'2015-01-01'" in sql and "DATE'2015-12-31'" in sql
    assert "country_code = 'US' AND is_national" in hc.national_years_sql("s.holidays", "US")


# --- con Spark ----------------------------------------------------------------------

@pytest.fixture(scope="module")
def calendar(spark, us_holidays):
    result = hc.build_holiday_calendar(
        spark, holidays=us_holidays, country_code="US", first=YEAR[0], last=YEAR[1], view="_cal")
    rows = {r.calendar_date: r for r in spark.table("_cal").collect()}
    return result, rows


@pytest.mark.spark
def test_un_dia_por_fila_y_cobertura_completa(calendar):
    result, rows = calendar
    assert len(rows) == 365
    assert result.passed


@pytest.mark.spark
def test_feriado_y_distancia(calendar):
    _, rows = calendar
    assert (rows[date(2015, 1, 1)].holiday_name, rows[date(2015, 1, 1)].days_to_nearest_holiday) == ("New Year's Day", 0)
    # El 4 de julio de 2015 cayó sábado: el feriado observado es el viernes 3
    assert (rows[date(2015, 7, 3)].holiday_name, rows[date(2015, 7, 4)].holiday_name) == ("Independence Day", None)
    assert rows[date(2015, 7, 4)].days_to_nearest_holiday == 1


@pytest.mark.spark
def test_no_cuentan_los_estatales_ni_otros_paises(calendar):
    _, rows = calendar
    assert rows[date(2015, 2, 12)].holiday_name is None  # Lincoln's Birthday es estatal
    assert rows[date(2015, 2, 12)].days_to_nearest_holiday == 4  # Washington's Birthday, el 16
    assert rows[date(2015, 7, 1)].holiday_name is None  # Canada Day es de otro país
    assert rows[date(2015, 7, 1)].days_to_nearest_holiday == 2


@pytest.mark.spark
def test_los_bordes_del_anio_miran_el_anio_siguiente(calendar):
    _, rows = calendar
    assert rows[date(2015, 12, 29)].days_to_nearest_holiday == 3  # Año Nuevo 2016, no Navidad (4)
    assert rows[date(2015, 12, 31)].days_to_nearest_holiday == 1


@pytest.mark.spark
def test_falta_el_anio_siguiente_bloquea(spark, us_holidays):
    result = hc.build_holiday_calendar(
        spark, holidays=us_holidays, country_code="US", first=date(2016, 1, 1), last=date(2016, 1, 31),
        view="_cal_2016")
    assert (result.passed, result.failed_rows) == (False, 1)  # falta 2017
