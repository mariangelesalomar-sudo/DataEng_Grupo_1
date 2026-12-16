"""Silver F3: un feriado por fila, tipado y validado.

De bronze.holidays_raw (una lista JSON por país y año) a silver.holidays:
- Grano: un feriado. Clave: (country_code, holiday_date, name); un mismo día puede tener más de
  un feriado (sobre todo los que rigen solo en algunos estados). Si Nager repite un feriado con
  distinto alcance o tipo, las entradas se juntan en una fila (source_entries dice cuántas).
- is_national = el "global" de Nager: rige en todo el país. Gold usa solo estos (D34): un vuelo
  cruza estados y un feriado estatal no afecta a todo el tráfico.
- Se guardan todos (también los estatales, con sus estados en `states`), para no perder la fuente.
- Re-ejecutable: reemplaza los años de la corrida (replaceWhere por país y año).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from .. import tables
from ..quality import Check, CheckResult, count_failures, raise_if_blocking, record_results

KEY = ("country_code", "holiday_date", "name")

# Esquema de un elemento de la respuesta (ver nager.py). Los campos que falten quedan en nulo.
ITEM_SCHEMA_DDL = (
    "array<struct<date:string, localName:string, name:string, countryCode:string, fixed:boolean, "
    "global:boolean, counties:array<string>, launchYear:int, types:array<string>>>"
)

TABLE_COMMENT = (
    "Silver F3: feriados públicos de Nager.Date (https://date.nager.at), un feriado por fila. "
    "Clave (country_code, holiday_date, name). is_national indica si rige en todo el país; Gold usa "
    "solo esos. Re-ejecutable: se reemplazan los años de la corrida."
)
COLUMN_COMMENTS = {
    "country_code": "País (ISO 3166-1 alfa-2), clave junto con holiday_date y name",
    "holiday_date": "Fecha del feriado tal como la informa Nager.Date (clave)",
    "year": "Año del feriado (el año pedido a la API)",
    "name": "Nombre en inglés (clave)",
    "local_name": "Nombre local",
    "is_national": "true si rige en todo el país (global de Nager); false si solo en algunos estados",
    "states": "Estados que Nager lista para el feriado (p. ej. US-CA). Vacío en los nacionales, salvo si "
              "además viene una entrada estatal (Columbus Day: bancario en todo el país, público en algunos)",
    "types": "Tipos según Nager.Date: Public, Bank, School, Authorities, Optional, Observance",
    "is_fixed_date": "true si cae siempre el mismo día del año (según Nager.Date)",
    "day_of_week": "Día de la semana (1 = lunes … 7 = domingo)",
    "api_country_code": "País informado en la respuesta (control: tiene que coincidir con country_code)",
    "source_entries": "Cuántas entradas de Nager se juntaron en esta fila (más de 1 si el feriado viene "
                      "repetido con distinto alcance o tipo según el estado)",
    "_batch_id": "Lote de bronze del que salió la fila",
    "_source_ingested_at": "Momento de carga en bronze",
    "_processed_at": "Momento en que se armó esta fila de silver",
}

CHECKS: tuple[Check, ...] = (
    Check("fecha_valida", "holiday_date IS NULL"),
    Check("fecha_en_el_anio_pedido", "holiday_date IS NOT NULL AND year(holiday_date) <> year"),
    Check("nombre_presente", "name IS NULL OR trim(name) = ''"),
    Check("pais_coincide", "api_country_code IS NOT NULL AND api_country_code <> country_code"),
    Check("estados_si_no_es_nacional", "NOT is_national AND size(states) = 0", "warn"),
)


# --- lógica pura --------------------------------------------------------------

def transform_sql(source: str) -> str:
    """De la vista de bronze (country_code, year, response_json, linaje) a un feriado por fila."""
    return f"""
WITH parsed AS (
  SELECT country_code, year, _batch_id, _ingested_at,
         from_json(response_json, '{ITEM_SCHEMA_DDL}') AS items
  FROM {source}
),
exploded AS (
  SELECT country_code, year, _batch_id, _ingested_at, explode(items) AS h
  FROM parsed
),
entries AS (
  SELECT
    country_code,
    try_cast(h.date AS DATE) AS holiday_date,
    year,
    nullif(trim(h.name), '') AS name,
    nullif(trim(h.localName), '') AS local_name,
    coalesce(h.global, false) AS is_national,
    coalesce(h.counties, CAST(array() AS array<string>)) AS states,
    coalesce(h.types, CAST(array() AS array<string>)) AS types,
    h.fixed AS is_fixed_date,
    upper(h.countryCode) AS api_country_code,
    _batch_id,
    _ingested_at
  FROM exploded
)
-- Nager repite un feriado cuando cambia su alcance o tipo según el estado (p. ej. Columbus Day:
-- "Public" en algunos estados y "Bank" en todo el país). Se juntan en una fila por
-- (país, fecha, nombre): nacional si alguna entrada lo es, y la unión de estados y tipos (D34).
SELECT
  country_code,
  holiday_date,
  year,
  name,
  min(local_name) AS local_name,
  bool_or(is_national) AS is_national,
  array_sort(array_distinct(flatten(collect_list(states)))) AS states,
  array_sort(array_distinct(flatten(collect_list(types)))) AS types,
  bool_or(is_fixed_date) AS is_fixed_date,
  dayofweek(holiday_date) AS dow_sunday_first,
  CASE WHEN count(DISTINCT api_country_code) > 1 THEN 'VARIOS' ELSE max(api_country_code) END
    AS api_country_code,
  count(*) AS source_entries,
  max(_batch_id) AS _batch_id,
  max(_ingested_at) AS _source_ingested_at,
  current_timestamp() AS _processed_at
FROM entries
GROUP BY country_code, holiday_date, year, name
"""


def years_predicate(country_code: str, years: Sequence[int]) -> str:
    """Predicado de replaceWhere: solo el país y los años de la corrida."""
    lo, hi = min(years), max(years)
    return f"country_code = '{country_code.upper()}' AND year >= {int(lo)} AND year <= {int(hi)}"


def year_checks(
    rows_by_year: Mapping[int, int],
    national_by_year: Mapping[int, int],
    years: Sequence[int],
    expected_national_min: int,
    expected_national_max: int,
) -> list[CheckResult]:
    """Controles por año (se cuentan años, no filas):

    - anios_sin_feriados (error): un año pedido que no tiene ningún feriado en bronze.
    - feriados_nacionales_esperados (warn): la cantidad de nacionales de un año fuera del rango
      esperado (EE.UU. tiene 10 feriados federales; Nager marca como nacionales los que rigen en
      todos los estados, que pueden ser alguno menos).
    """
    total = len(years)
    missing = sum(1 for y in years if rows_by_year.get(y, 0) == 0)
    out_of_range = sum(
        1 for y in years
        if rows_by_year.get(y, 0) > 0
        and not expected_national_min <= national_by_year.get(y, 0) <= expected_national_max
    )
    return [
        CheckResult("anios_sin_feriados", "error", missing, total),
        CheckResult("feriados_nacionales_esperados", "warn", out_of_range, total),
    ]


# --- Spark -------------------------------------------------------------------

def build_holidays(
    spark: Any,
    *,
    bronze_table: str,
    target_table: str,
    dq_table: str,
    country_code: str,
    years: Sequence[int],
    expected_national_min: int,
    expected_national_max: int,
    batch_id: str,
    dry_run: bool = False,
) -> list[CheckResult]:
    """Lee bronze, transforma, controla calidad y reemplaza los años de la corrida en silver."""
    from pyspark.sql import functions as F

    country = country_code.upper()
    lo, hi = min(years), max(years)
    (
        spark.table(bronze_table)
        .where((F.col("country_code") == country) & F.col("year").between(lo, hi))
        .select("country_code", "year", "response_json", "_batch_id", "_ingested_at")
        .createOrReplaceTempView("_holidays_raw_window")
    )
    df = (
        spark.sql(transform_sql("_holidays_raw_window"))
        # dayofweek de Spark empieza el domingo (1); se pasa a 1 = lunes … 7 = domingo
        .withColumn("day_of_week", ((F.col("dow_sunday_first") + 5) % 7) + 1)
        .drop("dow_sunday_first")
    )

    results = count_failures(df, CHECKS, unique_key=KEY)
    rows_by_year = {int(r["year"]): int(r["count"]) for r in df.groupBy("year").count().collect()}
    national_by_year = {
        int(r["year"]): int(r["count"])
        for r in df.where("is_national").groupBy("year").count().collect()
    }
    results += year_checks(rows_by_year, national_by_year, years, expected_national_min, expected_national_max)

    for y in years:
        print(f"  {country} {y}: {rows_by_year.get(y, 0)} feriados, {national_by_year.get(y, 0)} nacionales")
    if dry_run:
        for r in results:
            print(f"  [calidad] {r.check_name}: {r.failed_rows:,}/{r.total_rows:,} fallan ({r.severity})")
        print("  --dry-run: no se escribió nada.")
        return results

    record_results(spark, results, target_table, dq_table, batch_id)
    raise_if_blocking(results, target_table, dq_table)
    tables.replace_where(
        spark, df, target_table, years_predicate(country, years), TABLE_COMMENT, COLUMN_COMMENTS
    )
    return results
