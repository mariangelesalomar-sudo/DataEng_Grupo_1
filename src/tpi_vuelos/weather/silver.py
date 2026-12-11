"""Silver F2: clima horario por aeropuerto, con la hora del reloj del aeropuerto.

De bronze.weather_raw (una fila por aeropuerto y mes, JSON tal cual) a silver.weather_hourly
(una fila por aeropuerto y hora local).

La hora (verificado con la API, ver docs):
- Con timezone=auto, Open-Meteo devuelve la hora con un desfase FIJO (utc_offset_seconds) y sin
  horario de verano: el 8/3/2015 trae la hora 02:00 y el 1/7/2015 sigue en GMT-5 para Atlanta.
- Los vuelos traen la hora del RELOJ del aeropuerto (con horario de verano).
- Por eso: hora API -> UTC (restando utc_offset_seconds) -> hora del reloj con la zona IANA del
  aeropuerto (campo timezone de la respuesta). Sin esto, del 8/3 al 1/11 cada vuelo recibiría el
  clima de una hora después de su salida (dato corrido y fuga de información en la tabla de ML).
- 1/11 (fin del horario de verano): la hora 01:00 del reloj ocurre dos veces. Se conserva la
  primera (la de horario de verano) para que (aeropuerto, hora local) sea clave única.
- 8/3 (inicio): la hora 02:00 del reloj no existe; tampoco hay vuelos a esa hora.
- precipitation y snowfall son la suma de la hora ANTERIOR: el registro de las 14:00 cubre de
  13:00 a 14:00. Al unir con un vuelo se usa la hora de salida redondeada para abajo.

Implementación: la transformación usa funciones nativas de Spark (rápido, sin UDF). La versión
de referencia en Python (api_time_to_clock) se testea localmente, y antes de procesar la tarea
compara ambas sobre casos conocidos (verify_time_conversion): si no coinciden, frena.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

HOURLY_TABLE = "weather_hourly"
DQ_TABLE = "dq_results"
KEY = ("iata_code", "weather_ts_local")

TABLE_COMMENT = (
    "Silver F2: clima horario (reanálisis ERA5 vía Open-Meteo) por aeropuerto y hora del RELOJ "
    "del aeropuerto (con horario de verano). Una fila por (iata_code, weather_ts_local). "
    "Aproximación de grilla (~25 km), no medición de estación. "
    "Fuente: Zippenfenig, P. (2023), Open-Meteo.com Weather API; ERA5, Copernicus C3S."
)
COLUMN_COMMENTS = {
    "iata_code": "Código IATA del aeropuerto",
    "weather_date": "Fecha según el reloj del aeropuerto",
    "weather_hour": "Hora (0-23) según el reloj del aeropuerto: clave de unión con la hora de salida programada",
    "weather_ts_local": "Fecha y hora del reloj del aeropuerto (con horario de verano)",
    "weather_ts_utc": "Mismo instante en UTC",
    "api_time": "Hora tal como la devolvió la API (desfase fijo, sin horario de verano)",
    "utc_offset_seconds": "Desfase fijo que usó la API para api_time",
    "timezone": "Zona horaria IANA del aeropuerto según la API",
    "temperature_2m": "Temperatura a 2 m (°C), instantánea",
    "precipitation": "Precipitación (mm) acumulada en la hora ANTERIOR",
    "snowfall": "Nieve (cm) acumulada en la hora ANTERIOR",
    "wind_speed_10m": "Viento a 10 m (km/h), instantáneo",
    "wind_gusts_10m": "Ráfagas a 10 m (km/h), máximo de la hora anterior",
    "cloud_cover": "Nubosidad total (%)",
    "grid_latitude": "Latitud del punto de grilla ERA5 usado por la API",
    "grid_longitude": "Longitud del punto de grilla ERA5 usado por la API",
    "elevation": "Elevación del punto de grilla (m)",
    "_batch_id": "Lote de bronze del que salió la fila",
    "_source_ingested_at": "Momento de carga en bronze",
    "_processed_at": "Momento en que se armó esta fila de silver",
}


# --- lógica pura (referencia y reglas) -----------------------------------------

def api_time_to_clock(api_time: str, utc_offset_seconds: int, tz_name: str) -> tuple[datetime, datetime]:
    """Hora de la API -> (instante UTC, hora del reloj del aeropuerto), ambos sin zona.

    >>> api_time_to_clock("2015-07-01T14:00", -18000, "America/New_York")[1]
    datetime.datetime(2015, 7, 1, 15, 0)
    """
    api_ts = datetime.fromisoformat(api_time)
    utc = api_ts - timedelta(seconds=utc_offset_seconds)
    local = utc.replace(tzinfo=timezone.utc).astimezone(ZoneInfo(tz_name)).replace(tzinfo=None)
    return utc, local


def bronze_window(start: date, end: date) -> tuple[date, date]:
    """Períodos de bronze a leer: un día de margen a cada lado.

    Al pasar a la hora del reloj, la primera hora de un mes puede venir de la respuesta del
    mes anterior (p. ej. 1/5 00:00 de verano = 30/4 23:00 de la API).
    """
    return start - timedelta(days=1), end + timedelta(days=1)


def response_schema_ddl(variables: Sequence[str]) -> str:
    """Esquema (DDL) para leer el JSON de una ubicación de Open-Meteo."""
    hourly = ", ".join(["time: ARRAY<STRING>"] + [f"{v}: ARRAY<DOUBLE>" for v in variables])
    return (
        "latitude DOUBLE, longitude DOUBLE, elevation DOUBLE, utc_offset_seconds INT, "
        f"timezone STRING, hourly STRUCT<{hourly}>"
    )


# Casos para comparar la versión de Spark con la referencia (verify_time_conversion)
TIME_CASES: tuple[tuple[str, int, str], ...] = (
    ("2015-01-15T14:00", -18000, "America/New_York"),  # invierno: no cambia
    ("2015-07-01T14:00", -18000, "America/New_York"),  # verano: +1 h
    ("2015-03-08T01:00", -18000, "America/New_York"),  # antes del cambio
    ("2015-03-08T02:00", -18000, "America/New_York"),  # 02:00 API = 03:00 reloj
    ("2015-11-01T00:00", -18000, "America/New_York"),  # 01:00 de verano
    ("2015-11-01T01:00", -18000, "America/New_York"),  # 01:00 de invierno (repetida)
    ("2015-07-01T14:00", -25200, "America/Phoenix"),   # Arizona: sin horario de verano
    ("2015-07-01T14:00", -36000, "Pacific/Honolulu"),  # Hawái: sin horario de verano
    ("2015-07-31T23:00", -21600, "America/Chicago"),   # cruza de mes: 1/8 00:00 reloj
)


@dataclass(frozen=True)
class Check:
    name: str
    failing_rows: str  # expresión SQL verdadera para las filas que FALLAN
    severity: str = "error"  # "error" detiene la tarea; "warn" solo se registra


CHECKS: tuple[Check, ...] = (
    Check("hora_convertida", "weather_ts_local IS NULL OR weather_ts_utc IS NULL"),
    Check("zona_horaria_presente", "timezone IS NULL"),
    Check("temperatura_en_rango", "temperature_2m NOT BETWEEN -60 AND 60"),
    Check("precipitacion_no_negativa", "precipitation < 0"),
    Check("nieve_no_negativa", "snowfall < 0"),
    Check("viento_no_negativo", "wind_speed_10m < 0 OR wind_gusts_10m < 0"),
    Check("nubosidad_en_rango", "cloud_cover NOT BETWEEN 0 AND 100"),
    Check("variables_sin_nulos",
          "temperature_2m IS NULL OR precipitation IS NULL OR snowfall IS NULL OR "
          "wind_speed_10m IS NULL OR wind_gusts_10m IS NULL OR cloud_cover IS NULL", "warn"),
)


@dataclass(frozen=True)
class CheckResult:
    check_name: str
    severity: str
    failed_rows: int
    total_rows: int

    @property
    def passed(self) -> bool:
        return self.failed_rows == 0


def blocking_failures(results: Sequence[CheckResult]) -> list[CheckResult]:
    """Los controles de severidad 'error' que fallaron: detienen la tarea."""
    return [r for r in results if r.severity == "error" and not r.passed]


def results_from_counts(counts: Mapping[str, int], total: int, extra: Sequence[CheckResult] = ()) -> list[CheckResult]:
    """Arma los resultados de CHECKS a partir de los conteos de filas que fallan."""
    return [CheckResult(c.name, c.severity, int(counts.get(c.name) or 0), total) for c in CHECKS] + list(extra)


# --- Spark -------------------------------------------------------------------

def _hourly_columns(variables: Sequence[str]) -> str:
    return ",\n".join(f"  j.hourly.{v}[pos] AS {v}" for v in variables)


def transform_sql(source_view: str, variables: Sequence[str]) -> str:
    """SQL que expande el JSON y convierte la hora. Deja una fila por (aeropuerto, hora local)."""
    return f"""
WITH parsed AS (
  SELECT iata_code, _batch_id, _ingested_at,
         from_json(response_json, '{response_schema_ddl(variables)}') AS j
  FROM {source_view}
),
exploded AS (
  SELECT iata_code, _batch_id, _ingested_at, j, pos, api_time
  FROM parsed
  LATERAL VIEW posexplode(j.hourly.time) t AS pos, api_time
),
converted AS (
  SELECT
    iata_code,
    api_time,
    j.utc_offset_seconds AS utc_offset_seconds,
    j.timezone AS timezone,
    to_timestamp_ntz(api_time, "yyyy-MM-dd'T'HH:mm")
      - make_interval(0, 0, 0, 0, 0, 0, j.utc_offset_seconds) AS weather_ts_utc,
{_hourly_columns(variables)},
    j.latitude AS grid_latitude,
    j.longitude AS grid_longitude,
    j.elevation AS elevation,
    _batch_id,
    _ingested_at AS _source_ingested_at
  FROM exploded
),
localized AS (
  SELECT *, convert_timezone('UTC', timezone, weather_ts_utc) AS weather_ts_local
  FROM converted
),
ranked AS (
  SELECT *,
    row_number() OVER (PARTITION BY iata_code, weather_ts_utc ORDER BY _source_ingested_at DESC) AS dup_utc,
    row_number() OVER (PARTITION BY iata_code, weather_ts_local ORDER BY weather_ts_utc) AS dup_local
  FROM localized
)
SELECT
  iata_code,
  to_date(weather_ts_local) AS weather_date,
  hour(weather_ts_local) AS weather_hour,
  weather_ts_local, weather_ts_utc, api_time, utc_offset_seconds, timezone,
  {", ".join(variables)},
  grid_latitude, grid_longitude, elevation,
  _batch_id, _source_ingested_at,
  current_timestamp() AS _processed_at
FROM ranked
WHERE dup_utc = 1 AND dup_local = 1
"""


def verify_time_conversion(spark: Any) -> None:
    """Compara la conversión de Spark con la referencia en Python. Si difieren, frena."""
    rows = spark.createDataFrame(list(TIME_CASES), "api_time string, off int, tz string")
    rows.createOrReplaceTempView("_time_cases")
    got = spark.sql(
        """
        SELECT api_time, off, tz,
               convert_timezone('UTC', tz,
                 to_timestamp_ntz(api_time, "yyyy-MM-dd'T'HH:mm") - make_interval(0,0,0,0,0,0, off)
               ) AS local_ts
        FROM _time_cases
        """
    ).collect()
    mismatches = []
    for r in got:
        _, expected = api_time_to_clock(r["api_time"], r["off"], r["tz"])
        if r["local_ts"] != expected:
            mismatches.append(f"{r['tz']} {r['api_time']}: Spark={r['local_ts']} esperado={expected}")
    if len(got) != len(TIME_CASES) or mismatches:
        raise RuntimeError("La conversión de horas de Spark no coincide con la referencia: " + "; ".join(mismatches))


def build_weather_hourly(
    spark: Any,
    *,
    bronze_table: str,
    target_table: str,
    dq_table: str,
    variables: Sequence[str],
    start: date,
    end: date,
    batch_id: str,
) -> list[CheckResult]:
    """Lee bronze, transforma, controla calidad y reemplaza el rango [start, end] en silver."""
    from pyspark.sql import functions as F

    verify_time_conversion(spark)

    lo, hi = bronze_window(start, end)
    (
        spark.table(bronze_table)
        .where((F.col("period_end") >= F.lit(lo)) & (F.col("period_start") <= F.lit(hi)))
        .select("iata_code", "response_json", "_batch_id", "_ingested_at")
        .createOrReplaceTempView("_weather_raw_window")
    )
    df = spark.sql(transform_sql("_weather_raw_window", variables)).where(
        F.col("weather_date").between(F.lit(start), F.lit(end))
    )

    results = _run_checks(spark, df, target_table, dq_table, batch_id)
    blocking = blocking_failures(results)
    if blocking:
        raise RuntimeError(
            "Controles de calidad bloqueantes en " + target_table + ": "
            + "; ".join(f"{r.check_name}={r.failed_rows}" for r in blocking)
            + f" (ver {dq_table}). No se escribió nada."
        )

    predicate = f"weather_date >= '{start.isoformat()}' AND weather_date <= '{end.isoformat()}'"
    writer = df.write.format("delta")
    if spark.catalog.tableExists(target_table):
        writer.mode("overwrite").option("replaceWhere", predicate).saveAsTable(target_table)
    else:
        writer.saveAsTable(target_table)
        _comment_table(spark, target_table)
    return results


def _run_checks(spark: Any, df: Any, table_name: str, dq_table: str, batch_id: str) -> list[CheckResult]:
    """Evalúa todos los controles en una pasada, los registra en silver.dq_results y los devuelve."""
    from pyspark.sql import functions as F

    aggs = [F.count(F.lit(1)).alias("__total")] + [
        F.sum(F.when(F.expr(c.failing_rows), 1).otherwise(0)).alias(c.name) for c in CHECKS
    ]
    row = df.agg(*aggs).collect()[0]
    total = int(row["__total"])

    dupes = (
        df.groupBy(*KEY).count().where("count > 1")
        .agg(F.sum(F.col("count") - 1).alias("d")).collect()[0]["d"]
    )
    # Horas por (aeropuerto, día): 24, o 23 el día que empieza el horario de verano
    bad_days = df.groupBy("iata_code", "weather_date").count().where("count NOT IN (23, 24)").count()
    extra = [
        CheckResult("clave_unica(iata_code, weather_ts_local)", "error", int(dupes or 0), total),
        CheckResult("dias_con_23_o_24_horas", "warn", int(bad_days), total),
    ]
    results = results_from_counts(row.asDict(), total, extra)

    (
        spark.createDataFrame(
            [(batch_id, table_name, r.check_name, r.severity, r.failed_rows, r.total_rows, r.passed)
             for r in results],
            "_batch_id string, table_name string, check_name string, severity string, "
            "failed_rows long, total_rows long, passed boolean",
        )
        .withColumn("checked_at", F.current_timestamp())
        .write.format("delta").mode("append").saveAsTable(dq_table)
    )
    for r in results:
        print(f"  [calidad] {r.check_name}: {r.failed_rows:,}/{r.total_rows:,} fallan ({r.severity})")
    return results


def _sql_string(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _comment_table(spark: Any, table: str) -> None:
    spark.sql(f"COMMENT ON TABLE {table} IS {_sql_string(TABLE_COMMENT)}")
    existing = set(spark.table(table).columns)
    for column, text in COLUMN_COMMENTS.items():
        if column in existing:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT {_sql_string(text)}")
