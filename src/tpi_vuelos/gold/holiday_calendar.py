"""Feriados nacionales para Gold A (dim_date) y Gold B (D37 en docs/decisiones.md).

Las dos capas usan el mismo calendario, armado acá una sola vez:
- Solo los feriados nacionales de silver.holidays (is_national, D35): un vuelo une dos estados y un
  feriado estatal no afecta a todo el tráfico.
- La fecha es la observada, la que informa Nager.Date: el 4 de julio de 2015 cayó sábado y el día no
  laborable fue el viernes 3.
- days_to_nearest_holiday es la distancia en días al feriado nacional más cercano, antes o después
  (0 = es feriado). Para los primeros y los últimos días del rango puede ser un feriado del año
  anterior o del siguiente: por eso hacen falta los feriados de un año más a cada lado, y un control
  bloqueante lo verifica (silver los trae así por defecto, [holidays] extra_years_*).

No hay fuga: los feriados se publican con años de anticipación.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date
from typing import Any

from .. import tables
from ..quality import CheckResult


def required_years(first: date, last: date) -> range:
    """Años con feriados que necesita el rango [first, last]: uno más a cada lado."""
    return range(first.year - 1, last.year + 2)


def national_years_sql(holidays: str, country_code: str) -> str:
    """Los años que tienen al menos un feriado nacional del país."""
    return (
        f"SELECT DISTINCT year(holiday_date) AS year FROM {holidays} "
        f"WHERE country_code = {tables.sql_string(country_code)} AND is_national AND holiday_date IS NOT NULL"
    )


def coverage_result(present_years: Iterable[int], first: date, last: date) -> CheckResult:
    """Control bloqueante: falta algún año de feriados nacionales que necesita el rango."""
    needed = required_years(first, last)
    present = set(present_years)
    missing = [y for y in needed if y not in present]
    return CheckResult("feriados_nacionales_de_todos_los_anios", "error", len(missing), len(needed))


def holiday_calendar_sql(holidays: str, country_code: str, first: date, last: date) -> str:
    """Un día por fila entre first y last: nombre del feriado nacional y distancia al más cercano.

    Si un mismo día tuviera dos feriados nacionales, los nombres se juntan con " / ".
    """
    return f"""
WITH days AS (
  SELECT explode(sequence(DATE'{first.isoformat()}', DATE'{last.isoformat()}', INTERVAL 1 DAY)) AS calendar_date
),
national AS (
  SELECT holiday_date, concat_ws(' / ', array_sort(collect_set(name))) AS holiday_name
  FROM {holidays}
  WHERE country_code = {tables.sql_string(country_code)} AND is_national AND holiday_date IS NOT NULL
  GROUP BY holiday_date
)
SELECT
  days.calendar_date,
  max(CASE WHEN n.holiday_date = days.calendar_date THEN n.holiday_name END) AS holiday_name,
  CAST(min(abs(datediff(n.holiday_date, days.calendar_date))) AS INT) AS days_to_nearest_holiday
FROM days
LEFT JOIN national n ON true
GROUP BY days.calendar_date
"""


def build_holiday_calendar(
    spark: Any, *, holidays: str, country_code: str, first: date, last: date, view: str
) -> CheckResult:
    """Deja el calendario de [first, last] en la vista `view` y devuelve el control de cobertura."""
    present = [r["year"] for r in spark.sql(national_years_sql(holidays, country_code)).collect()]
    spark.sql(holiday_calendar_sql(holidays, country_code, first, last)).createOrReplaceTempView(view)
    result = coverage_result(present, first, last)
    if not result.passed:
        missing = sorted(set(required_years(first, last)) - set(present))
        print(f"  [feriados] faltan feriados nacionales de {country_code} para: {missing}")
    return result
