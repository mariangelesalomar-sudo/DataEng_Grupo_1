"""Silver F1: vuelos tipados, validados y con una clave por vuelo.

De bronze.flights (flights.csv tal cual, todo texto) a:
- silver.flights: un vuelo programado por fila, incluidos cancelados y desviados.
- silver.flights_quarantine: las filas que no se pueden usar, con el motivo.
- silver.airport_code_map: la traducción de los códigos de aeropuerto de octubre.

Decisiones (ver docs/decisiones.md, D13 a D18):
- Clave del vuelo: fecha, aerolínea, número de vuelo, aeropuerto de origen y salida programada.
  En 2015 hay un solo caso repetido (AA 803 del 29/8, STT 14:35): se conserva el vuelo que no
  fue cancelado y el otro va a cuarentena como duplicate_key.
- Hora de salida: flights.csv trae HHMM en hora del RELOJ del aeropuerto de origen, sin ceros a
  la izquierda ("5" = 00:05). scheduled_departure_local es fecha + esa hora, y
  scheduled_departure_hour_local la redondea hacia abajo: es la clave de unión con
  silver.weather_hourly.weather_ts_local (un vuelo de las 14:35 toma el clima de las 14:00).
  2400, si apareciera, es la medianoche del día siguiente.
- Octubre: los aeropuertos vienen como códigos numéricos del BTS. Se traducen buscando el mismo
  vuelo (aerolínea, número, hora de salida programada y distancia) en septiembre y noviembre, que
  traen IATA. Una traducción se acepta solo si tiene evidencia suficiente, si casi todos los
  vuelos coinciden en el mismo IATA y si ese IATA no queda asignado a otro código.
  Lo que no se traduce va a cuarentena como untranslated_airport_code.
- Las columnas de operación real, estado final y causas de demora se conservan: Gold A las
  necesita. No pueden ser predictoras en Gold B (información posterior a la salida).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Any

from ..quality import Check, CheckResult, count_failures, raise_if_blocking, record_results

IATA_REGEX = "^[A-Z]{3}$"
_IATA = re.compile(IATA_REGEX)

# Clave de negocio de un vuelo en silver.flights
KEY = ("flight_date", "airline_code", "flight_number", "origin_airport", "scheduled_departure_local")

# Motivos de cuarentena, en el orden en que se evalúan (el primero que aplica)
QUARANTINE_REASONS = (
    "invalid_date",
    "missing_airline",
    "missing_flight_number",
    "invalid_scheduled_departure",
    "untranslated_airport_code",
    "duplicate_key",
)

# Columnas enteras de flights.csv -> nombre en silver
INT_COLUMNS = {
    "SCHEDULED_ARRIVAL": "scheduled_arrival_hhmm",
    "SCHEDULED_TIME": "scheduled_time",
    "DISTANCE": "distance",
    "DEPARTURE_TIME": "departure_time_hhmm",
    "DEPARTURE_DELAY": "departure_delay",
    "TAXI_OUT": "taxi_out",
    "WHEELS_OFF": "wheels_off_hhmm",
    "ELAPSED_TIME": "elapsed_time",
    "AIR_TIME": "air_time",
    "WHEELS_ON": "wheels_on_hhmm",
    "TAXI_IN": "taxi_in",
    "ARRIVAL_TIME": "arrival_time_hhmm",
    "ARRIVAL_DELAY": "arrival_delay",
    "AIR_SYSTEM_DELAY": "air_system_delay",
    "SECURITY_DELAY": "security_delay",
    "AIRLINE_DELAY": "airline_delay",
    "LATE_AIRCRAFT_DELAY": "late_aircraft_delay",
    "WEATHER_DELAY": "weather_delay",
}

TABLE_COMMENT = (
    "Silver F1: vuelos domésticos de EE.UU. 2015 (Kaggle, USDOT, CC0) tipados y validados. "
    "Una fila por vuelo programado (incluye cancelados y desviados), clave "
    "(flight_date, airline_code, flight_number, origin_airport, scheduled_departure_local). "
    "Horarios en hora del reloj del aeropuerto. Octubre: códigos BTS traducidos a IATA "
    "(ver silver.airport_code_map)."
)
COLUMN_COMMENTS = {
    "flight_id": "Clave subrogada determinística (xxhash64 de la clave de negocio)",
    "flight_date": "Fecha del vuelo (YEAR, MONTH, DAY)",
    "day_of_week": "Día de la semana del dataset: 1 = lunes ... 7 = domingo",
    "airline_code": "Código IATA de la aerolínea",
    "flight_number": "Número de vuelo",
    "tail_number": "Matrícula del avión; puede faltar",
    "origin_airport": "Código IATA del aeropuerto de origen (en octubre, traducido del código BTS)",
    "destination_airport": "Código IATA del aeropuerto de destino (en octubre, traducido del código BTS)",
    "origin_airport_raw": "Código de origen tal como vino en flights.csv",
    "destination_airport_raw": "Código de destino tal como vino en flights.csv",
    "airport_codes_translated": "True si origen o destino vinieron como código BTS y se tradujeron",
    "scheduled_departure_hhmm": "Salida programada tal como viene (HHMM, hora local del origen)",
    "scheduled_departure_local": "Fecha y hora de salida programada, hora del reloj del aeropuerto de origen",
    "scheduled_departure_hour_local": "Salida programada redondeada hacia abajo a la hora: une con silver.weather_hourly.weather_ts_local",
    "scheduled_arrival_hhmm": "Llegada programada (HHMM, hora local del destino; puede ser del día siguiente)",
    "scheduled_time": "Duración programada (min)",
    "distance": "Distancia (millas)",
    "departure_delay": "Retraso de salida (min); operación real, no apto como predictora",
    "arrival_delay": "Retraso de llegada (min); operación real, no apto como predictora",
    "is_cancelled": "Vuelo cancelado",
    "is_diverted": "Vuelo desviado",
    "cancellation_reason": "A aerolínea, B clima, C sistema aéreo, D seguridad",
    "is_arrival_delayed_15": "Llegada con 15 min o más de retraso; null si cancelado o desviado",
    "_batch_id": "Lote de bronze del que salió la fila",
    "_source_ingested_at": "Momento de carga en bronze",
    "_processed_at": "Momento en que se armó esta fila de silver",
}
CODE_MAP_COMMENT = (
    "Silver F1: traducción de los códigos numéricos de aeropuerto del BTS (octubre 2015) a IATA, "
    "inferida buscando el mismo vuelo en los meses de referencia. Solo status = 'mapped' se usa."
)


# --- lógica pura: horarios --------------------------------------------------------

def parse_hhmm(value: str | None) -> tuple[int, int] | None:
    """'1435' -> (14, 35); '5' -> (0, 5); '2400' -> (24, 0). None si no es un horario válido."""
    s = (value or "").strip()
    if not s.isdigit() or len(s) > 4:
        return None
    hour, minute = divmod(int(s), 100)
    if minute > 59 or hour > 24 or (hour == 24 and minute > 0):
        return None
    return hour, minute


def scheduled_departure_local(flight_date: date, hhmm: str | None) -> datetime | None:
    """Fecha + hora del reloj. 2400 es la medianoche del día siguiente.

    >>> scheduled_departure_local(date(2015, 7, 1), "1435")
    datetime.datetime(2015, 7, 1, 14, 35)
    """
    parsed = parse_hhmm(hhmm)
    if parsed is None:
        return None
    hour, minute = parsed
    return datetime.combine(flight_date, time()) + timedelta(hours=hour, minutes=minute)


# --- lógica pura: traducción de códigos BTS -------------------------------------

@dataclass(frozen=True)
class CodeMapping:
    """Resultado de traducir un código BTS. Solo status == 'mapped' se usa en silver.flights."""

    bts_code: str
    iata_code: str | None
    status: str  # mapped | no_evidence | insufficient_evidence | low_agreement | collision
    flights_with_code: int  # vuelos de octubre que traen este código (origen o destino)
    evidence_flights: int  # vuelos con un equivalente en los meses de referencia
    supporting_flights: int  # de esos, los que apuntan al IATA elegido
    agreement: float | None  # supporting / evidence


def is_iata(code: str | None) -> bool:
    return bool(code) and bool(_IATA.match(code))


def decide_code_map(
    votes: Mapping[str, Mapping[str, int]],
    flights_per_code: Mapping[str, int],
    min_agreement: float,
    min_flights: int,
) -> list[CodeMapping]:
    """Decide la traducción de cada código BTS a partir de los votos.

    votes[bts][iata] = vuelos de ese código cuyo equivalente en los meses de referencia usa ese IATA.
    Se acepta el IATA más votado si hay al menos min_flights de evidencia, si al menos
    min_agreement de los votos coinciden y si ningún otro código queda con el mismo IATA
    (en ese caso los dos quedan como 'collision': preferimos no traducir antes que traducir mal).
    """
    decided: list[CodeMapping] = []
    for code in sorted(flights_per_code):
        n_code = int(flights_per_code[code])
        candidates = {k: int(v) for k, v in (votes.get(code) or {}).items() if is_iata(k)}
        evidence = sum(candidates.values())
        if not evidence:
            decided.append(CodeMapping(code, None, "no_evidence", n_code, 0, 0, None))
            continue
        best, support = min(candidates.items(), key=lambda kv: (-kv[1], kv[0]))
        agreement = support / evidence
        if evidence < min_flights:
            status = "insufficient_evidence"
        elif agreement < min_agreement:
            status = "low_agreement"
        else:
            status = "mapped"
        decided.append(CodeMapping(code, best, status, n_code, evidence, support, round(agreement, 4)))

    taken: dict[str, int] = {}
    for m in decided:
        if m.status == "mapped":
            taken[m.iata_code] = taken.get(m.iata_code, 0) + 1
    return [
        CodeMapping(m.bts_code, m.iata_code, "collision", m.flights_with_code, m.evidence_flights,
                    m.supporting_flights, m.agreement)
        if m.status == "mapped" and taken[m.iata_code] > 1 else m
        for m in decided
    ]


def summarize_code_map(mappings: Iterable[CodeMapping]) -> dict[str, tuple[int, int]]:
    """Por status: (códigos, vuelos). Para el log y el informe."""
    out: dict[str, tuple[int, int]] = {}
    for m in mappings:
        codes, flights = out.get(m.status, (0, 0))
        out[m.status] = (codes + 1, flights + m.flights_with_code)
    return out


# --- SQL ---------------------------------------------------------------------

def _signature(alias: str = "") -> str:
    p = f"{alias}." if alias else ""
    return f"{p}airline, {p}flight_number, {p}dep, {p}distance"


def code_map_votes_sql(source_view: str, reference_months: Sequence[int]) -> str:
    """SQL de los votos: para cada código BTS, a qué IATA apunta el mismo vuelo en los meses de referencia.

    Firma del vuelo: aerolínea, número de vuelo, salida programada y distancia. En los meses de
    referencia se toma, para cada firma, el par (origen, destino) IATA más frecuente.
    """
    months = ", ".join(str(int(m)) for m in reference_months)
    return f"""
WITH base AS (
  SELECT upper(trim(AIRLINE)) AS airline, trim(FLIGHT_NUMBER) AS flight_number,
         trim(SCHEDULED_DEPARTURE) AS dep, trim(DISTANCE) AS distance,
         upper(trim(ORIGIN_AIRPORT)) AS o, upper(trim(DESTINATION_AIRPORT)) AS d,
         try_cast(MONTH AS INT) AS month
  FROM {source_view}
),
ref AS (
  SELECT {_signature()}, o, d, count(*) AS n
  FROM base
  WHERE month IN ({months}) AND o RLIKE '{IATA_REGEX}' AND d RLIKE '{IATA_REGEX}'
  GROUP BY {_signature()}, o, d
),
best AS (
  SELECT {_signature()}, o, d FROM (
    SELECT *, row_number() OVER (PARTITION BY {_signature()} ORDER BY n DESC, o, d) AS rk FROM ref
  ) WHERE rk = 1
),
bts AS (
  SELECT {_signature()}, o, d, count(*) AS n
  FROM base
  WHERE NOT (coalesce(o RLIKE '{IATA_REGEX}', false) AND coalesce(d RLIKE '{IATA_REGEX}', false))
  GROUP BY {_signature()}, o, d
),
votes AS (
  SELECT b.o AS bts_code, r.o AS iata_code, b.n AS n
  FROM bts b JOIN best r USING ({_signature()})
  WHERE NOT coalesce(b.o RLIKE '{IATA_REGEX}', false)
  UNION ALL
  SELECT b.d AS bts_code, r.d AS iata_code, b.n AS n
  FROM bts b JOIN best r USING ({_signature()})
  WHERE NOT coalesce(b.d RLIKE '{IATA_REGEX}', false)
)
SELECT bts_code, iata_code, sum(n) AS flights
FROM votes
GROUP BY bts_code, iata_code
"""


def bts_code_counts_sql(source_view: str) -> str:
    """Cuántos vuelos traen cada código no IATA (como origen o como destino)."""
    return f"""
SELECT code, count(*) AS flights FROM (
  SELECT upper(trim(ORIGIN_AIRPORT)) AS code FROM {source_view}
  UNION ALL
  SELECT upper(trim(DESTINATION_AIRPORT)) AS code FROM {source_view}
)
WHERE code IS NOT NULL AND code <> '' AND NOT code RLIKE '{IATA_REGEX}'
GROUP BY code
"""


def transform_sql(source_view: str, code_map_view: str, delay_threshold: int) -> str:
    """SQL de bronze a silver: tipa, traduce aeropuertos, arma la hora de salida y marca cuarentena.

    Devuelve todas las filas con _quarantine_reason (null = válida).
    """
    ints = ",\n    ".join(f"try_cast({src} AS INT) AS {dst}" for src, dst in INT_COLUMNS.items())
    return f"""
WITH typed AS (
  SELECT
    try_cast(YEAR AS INT) AS y, try_cast(MONTH AS INT) AS m, try_cast(DAY AS INT) AS d,
    try_cast(DAY_OF_WEEK AS INT) AS day_of_week,
    nullif(upper(trim(AIRLINE)), '') AS airline_code,
    try_cast(FLIGHT_NUMBER AS INT) AS flight_number,
    nullif(upper(trim(TAIL_NUMBER)), '') AS tail_number,
    nullif(upper(trim(ORIGIN_AIRPORT)), '') AS origin_airport_raw,
    nullif(upper(trim(DESTINATION_AIRPORT)), '') AS destination_airport_raw,
    trim(SCHEDULED_DEPARTURE) AS dep_raw,
    {ints},
    coalesce(try_cast(DIVERTED AS INT) = 1, false) AS is_diverted,
    coalesce(try_cast(CANCELLED AS INT) = 1, false) AS is_cancelled,
    nullif(upper(trim(CANCELLATION_REASON)), '') AS cancellation_reason,
    _batch_id,
    _ingested_at AS _source_ingested_at
  FROM {source_view}
),
month_start AS (
  -- CASE evalúa make_date solo si los valores son válidos (con ANSI, una fecha inválida falla)
  SELECT *, CASE WHEN y BETWEEN 1900 AND 2100 AND m BETWEEN 1 AND 12 THEN make_date(y, m, 1) END AS _month_start
  FROM typed
),
dated AS (
  SELECT *, CASE WHEN d BETWEEN 1 AND day(last_day(_month_start)) THEN make_date(y, m, d) END AS flight_date
  FROM month_start
),
departure AS (
  SELECT *,
    CASE WHEN dep_raw RLIKE '^[0-9]{{1,4}}$' THEN CAST(dep_raw AS INT) END AS scheduled_departure_hhmm
  FROM dated
),
timed AS (
  SELECT *,
    CASE
      WHEN flight_date IS NOT NULL AND scheduled_departure_hhmm IS NOT NULL
       AND scheduled_departure_hhmm % 100 <= 59 AND scheduled_departure_hhmm <= 2400
      THEN CAST(flight_date AS TIMESTAMP_NTZ)
           + make_interval(0, 0, 0, 0, scheduled_departure_hhmm DIV 100, scheduled_departure_hhmm % 100, 0)
    END AS scheduled_departure_local
  FROM departure
),
mapped AS (
  SELECT t.*,
    CASE WHEN t.origin_airport_raw RLIKE '{IATA_REGEX}' THEN t.origin_airport_raw ELSE mo.iata_code END AS origin_airport,
    CASE WHEN t.destination_airport_raw RLIKE '{IATA_REGEX}' THEN t.destination_airport_raw ELSE md.iata_code END AS destination_airport,
    NOT (coalesce(t.origin_airport_raw RLIKE '{IATA_REGEX}', false)
         AND coalesce(t.destination_airport_raw RLIKE '{IATA_REGEX}', false)) AS airport_codes_translated
  FROM timed t
  LEFT JOIN {code_map_view} mo ON t.origin_airport_raw = mo.bts_code
  LEFT JOIN {code_map_view} md ON t.destination_airport_raw = md.bts_code
),
flagged AS (
  SELECT *,
    CASE
      WHEN flight_date IS NULL THEN 'invalid_date'
      WHEN airline_code IS NULL THEN 'missing_airline'
      WHEN flight_number IS NULL THEN 'missing_flight_number'
      WHEN scheduled_departure_local IS NULL THEN 'invalid_scheduled_departure'
      WHEN origin_airport IS NULL OR destination_airport IS NULL THEN 'untranslated_airport_code'
    END AS _reason
  FROM mapped
),
ranked AS (
  -- Clave repetida entre filas válidas: se conserva la que no fue cancelada ni desviada
  SELECT *,
    row_number() OVER (
      PARTITION BY _reason IS NULL, {", ".join(KEY)}
      ORDER BY is_cancelled, is_diverted, _source_ingested_at DESC, tail_number
    ) AS _dup_rank
  FROM flagged
)
SELECT
  xxhash64({", ".join(f"CAST({k} AS STRING)" for k in KEY)}) AS flight_id,
  flight_date, day_of_week, airline_code, flight_number, tail_number,
  origin_airport, destination_airport, origin_airport_raw, destination_airport_raw, airport_codes_translated,
  scheduled_departure_hhmm, scheduled_departure_local,
  scheduled_departure_local - make_interval(0, 0, 0, 0, 0, minute(scheduled_departure_local), 0)
    AS scheduled_departure_hour_local,
  {", ".join(INT_COLUMNS.values())},
  is_cancelled, is_diverted, cancellation_reason,
  CASE WHEN is_cancelled OR is_diverted THEN NULL ELSE arrival_delay >= {int(delay_threshold)} END
    AS is_arrival_delayed_15,
  _batch_id, _source_ingested_at, current_timestamp() AS _processed_at,
  CASE WHEN _reason IS NULL AND _dup_rank > 1 THEN 'duplicate_key' ELSE _reason END AS _quarantine_reason
FROM ranked
"""


# --- controles de calidad -------------------------------------------------------

# Se evalúan sobre las filas válidas, con las banderas _airline_known / _origin_known / _destination_known
CHECKS: tuple[Check, ...] = (
    Check("aerolinea_existe", "NOT _airline_known"),
    Check("distancia_positiva", "distance IS NULL OR distance <= 0"),
    Check("salida_programada_presente", "scheduled_departure_local IS NULL"),
    Check("origen_existe_en_airports", "NOT _origin_known", "warn"),
    Check("destino_existe_en_airports", "NOT _destination_known", "warn"),
    # DAY_OF_WEEK del dataset: 1 = lunes ... 7 = domingo; weekday(): 0 = lunes
    Check("dia_semana_coherente", "day_of_week <> weekday(flight_date) + 1", "warn"),
    Check("duracion_programada_positiva", "scheduled_time IS NULL OR scheduled_time <= 0", "warn"),
    Check("completado_con_demora_de_llegada",
          "NOT is_cancelled AND NOT is_diverted AND arrival_delay IS NULL", "warn"),
    Check("cancelado_sin_hora_de_llegada", "is_cancelled AND arrival_time_hhmm IS NOT NULL", "warn"),
    Check("matricula_presente", "tail_number IS NULL", "warn"),
)


# --- Spark -------------------------------------------------------------------

def build_code_map(
    spark: Any,
    source_view: str,
    reference_months: Sequence[int],
    min_agreement: float,
    min_flights: int,
) -> list[CodeMapping]:
    """Spark agrega los votos (quedan unas pocas centenas de filas) y Python decide."""
    votes: dict[str, dict[str, int]] = {}
    for r in spark.sql(code_map_votes_sql(source_view, reference_months)).collect():
        votes.setdefault(r["bts_code"], {})[r["iata_code"]] = int(r["flights"])
    counts = {r["code"]: int(r["flights"]) for r in spark.sql(bts_code_counts_sql(source_view)).collect()}
    return decide_code_map(votes, counts, min_agreement, min_flights)


def _code_map_df(spark: Any, mappings: Sequence[CodeMapping]) -> Any:
    from pyspark.sql import functions as F

    return spark.createDataFrame(
        [(m.bts_code, m.iata_code, m.status, m.flights_with_code, m.evidence_flights,
          m.supporting_flights, m.agreement) for m in mappings],
        "bts_code string, iata_code string, status string, flights_with_code long, "
        "evidence_flights long, supporting_flights long, agreement double",
    ).withColumn("_processed_at", F.current_timestamp())


def _with_reference_flags(spark: Any, valid: Any, airlines_table: str, airports_table: str) -> Any:
    from pyspark.sql import functions as F

    airlines = spark.table(airlines_table).select(F.upper(F.trim("IATA_CODE")).alias("_a")).distinct()
    airports = spark.table(airports_table).select(F.upper(F.trim("IATA_CODE")).alias("_ap")).distinct()
    return (
        valid.join(airlines, valid.airline_code == airlines._a, "left")
        .withColumn("_airline_known", F.col("_a").isNotNull())
        .join(airports.withColumnRenamed("_ap", "_o"), F.col("origin_airport") == F.col("_o"), "left")
        .withColumn("_origin_known", F.col("_o").isNotNull())
        .join(airports.withColumnRenamed("_ap", "_d"), F.col("destination_airport") == F.col("_d"), "left")
        .withColumn("_destination_known", F.col("_d").isNotNull())
    )


def build_silver_flights(
    spark: Any,
    *,
    bronze_table: str,
    airlines_table: str,
    airports_table: str,
    target_table: str,
    quarantine_table: str,
    code_map_table: str,
    dq_table: str,
    start: date,
    end: date,
    batch_id: str,
    delay_threshold: int,
    reference_months: Sequence[int],
    min_agreement: float,
    min_flights: int,
    dry_run: bool = False,
) -> list[CheckResult]:
    """Traduce códigos, transforma, controla calidad y reemplaza el rango [start, end].

    La traducción de códigos se calcula sobre todo bronze (los meses de referencia pueden quedar
    fuera del rango de la corrida). Con dry_run no escribe nada: solo muestra conteos y controles.
    """
    from pyspark.sql import functions as F

    spark.table(bronze_table).createOrReplaceTempView("_flights_bronze")

    mappings = build_code_map(spark, "_flights_bronze", reference_months, min_agreement, min_flights)
    for status, (codes, flights) in sorted(summarize_code_map(mappings).items()):
        print(f"  [octubre] {status}: {codes} códigos, {flights:,} apariciones en vuelos")
    map_df = _code_map_df(spark, mappings)
    map_df.where("status = 'mapped'").select("bts_code", "iata_code").createOrReplaceTempView("_code_map")

    all_rows = spark.sql(transform_sql("_flights_bronze", "_code_map", delay_threshold)).where(
        F.col("flight_date").between(F.lit(start), F.lit(end)) | F.col("flight_date").isNull()
    )
    valid = all_rows.where(F.col("_quarantine_reason").isNull()).drop("_quarantine_reason")
    quarantine = all_rows.where(F.col("_quarantine_reason").isNotNull())

    results = count_failures(
        _with_reference_flags(spark, valid, airlines_table, airports_table), CHECKS, unique_key=KEY
    )
    reasons = {r["_quarantine_reason"]: int(r["count"]) for r in quarantine.groupBy("_quarantine_reason").count().collect()}
    for reason, n in sorted(reasons.items()):
        print(f"  [cuarentena] {reason}: {n:,}")
    results.append(CheckResult("filas_en_cuarentena", "warn", sum(reasons.values()), results[0].total_rows + sum(reasons.values())))

    if dry_run:
        for r in results:
            print(f"  [calidad] {r.check_name}: {r.failed_rows:,}/{r.total_rows:,} fallan ({r.severity})")
        print("  dry-run: no se escribió nada.")
        return results

    record_results(spark, results, target_table, dq_table, batch_id)
    raise_if_blocking(results, target_table, dq_table)

    map_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(code_map_table)
    _comment(spark, code_map_table, CODE_MAP_COMMENT, {})

    in_range = f"flight_date >= '{start.isoformat()}' AND flight_date <= '{end.isoformat()}'"
    _replace(spark, valid, target_table, in_range, TABLE_COMMENT, COLUMN_COMMENTS)
    _replace(spark, quarantine, quarantine_table, f"({in_range}) OR flight_date IS NULL",
             "Silver F1: vuelos que no pasaron las reglas de silver, con el motivo en _quarantine_reason.",
             {"_quarantine_reason": "Motivo: " + ", ".join(QUARANTINE_REASONS)})
    return results


def _replace(spark: Any, df: Any, table: str, predicate: str, comment: str, column_comments: Mapping[str, str]) -> None:
    """Reemplaza solo las filas del predicado (re-ejecutable sin duplicar)."""
    writer = df.write.format("delta")
    if spark.catalog.tableExists(table):
        writer.mode("overwrite").option("replaceWhere", predicate).saveAsTable(table)
    else:
        writer.saveAsTable(table)
        _comment(spark, table, comment, column_comments)


def _sql_string(text: str) -> str:
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _comment(spark: Any, table: str, comment: str, column_comments: Mapping[str, str]) -> None:
    spark.sql(f"COMMENT ON TABLE {table} IS {_sql_string(comment)}")
    existing = set(spark.table(table).columns)
    for column, text in column_comments.items():
        if column in existing:
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN `{column}` COMMENT {_sql_string(text)}")
