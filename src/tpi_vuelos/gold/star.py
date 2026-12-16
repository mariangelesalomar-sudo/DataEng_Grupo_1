"""Gold A: modelo estrella de puntualidad (D21 a D24 en docs/decisiones.md).

Lee solo de silver y publica en gold:
- fact_flights: una fila por vuelo programado (incluye cancelados y desviados), con las claves de
  sus dimensiones, las medidas de demora y los indicadores de puntualidad.
- dim_date, dim_airline, dim_airport (se usa dos veces: origen y destino) y dim_weather.
  dim_date suma los feriados nacionales de silver.holidays (D37, gold/holiday_calendar.py).

Decisiones:
- Claves: dim_date usa la fecha como entero yyyymmdd. Aerolínea, aeropuerto y clima usan
  xxhash64 de su clave natural: no cambian entre corridas, así la tabla de hechos se puede
  reemplazar por rango sin reconstruir el resto. Cada dimensión tiene un miembro -1
  ("desconocido" / "Sin dato"): todo vuelo se vincula con todas sus dimensiones.
- Clima: el del aeropuerto de origen a la hora de salida programada redondeada hacia abajo, solo
  para los N orígenes con más vuelos (silver.weather_airports.rank <= N; la consigna pide 50). Los
  demás vuelos apuntan a "Sin dato". dim_weather es una dimensión de categorías (precipitación,
  viento con ráfagas, nieve, helada): 48 combinaciones fijas más "Sin dato"; los umbrales están en config.
- La tabla de hechos se busca la clave de cada dimensión por su código (lookup); si no la
  encuentra, usa -1 y un control de aviso lo cuenta.

La lógica pura (categorías, combinaciones, SQL) se testea sin Spark; build_star corre en
Databricks o con Databricks Connect.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from itertools import product
from typing import Any

from .. import tables
from ..quality import Check, CheckResult, count_failures, raise_if_blocking, record_results
from .holiday_calendar import build_holiday_calendar

UNKNOWN_KEY = -1
NO_DATA = "Sin dato"
PRECIPITATION_CATEGORIES = ("Sin lluvia", "Leve", "Moderada", "Fuerte")
WIND_CATEGORIES = ("Leve", "Moderado", "Fuerte")
MONTH_NAMES = ("Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio", "Agosto",
               "Septiembre", "Octubre", "Noviembre", "Diciembre")
DAY_NAMES = ("Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo")
CANCELLATION_REASONS = {"A": "Aerolínea", "B": "Clima", "C": "Sistema aéreo nacional", "D": "Seguridad"}


# --- lógica pura: categorías de clima ---------------------------------------------

@dataclass(frozen=True)
class WeatherThresholds:
    rain_min_mm: float
    rain_moderate_min_mm: float
    rain_heavy_min_mm: float
    wind_moderate_min_kmh: float
    wind_strong_min_kmh: float
    wind_gust_strong_min_kmh: float
    snow_min_cm: float
    frost_max_temp_c: float

    def __post_init__(self) -> None:
        if not 0 < self.rain_min_mm < self.rain_moderate_min_mm < self.rain_heavy_min_mm:
            raise ValueError("Umbrales de lluvia: se espera 0 < mínimo < moderada < fuerte")
        if not 0 < self.wind_moderate_min_kmh < self.wind_strong_min_kmh:
            raise ValueError("Umbrales de viento: se espera 0 < moderado < fuerte")
        if self.wind_gust_strong_min_kmh < self.wind_strong_min_kmh:
            raise ValueError("El umbral de ráfagas no puede ser menor que el de viento fuerte sostenido")
        if self.snow_min_cm <= 0:
            raise ValueError("snow_min_cm tiene que ser positivo")

    @classmethod
    def from_config(cls, gold: Mapping[str, Any]) -> WeatherThresholds:
        return cls(*(float(gold[name]) for name in cls.__dataclass_fields__))


def precipitation_category(mm: float | None, t: WeatherThresholds) -> str | None:
    """Precipitación de la hora anterior (mm): Sin lluvia / Leve / Moderada / Fuerte."""
    if mm is None:
        return None
    if mm < t.rain_min_mm:
        return "Sin lluvia"
    if mm < t.rain_moderate_min_mm:
        return "Leve"
    if mm <= t.rain_heavy_min_mm:
        return "Moderada"
    return "Fuerte"


def wind_category(kmh: float | None, gust_kmh: float | None, t: WeatherThresholds) -> str | None:
    """Viento a 10 m (km/h): Leve / Moderado / Fuerte.

    Fuerte si el sostenido llega a Beaufort 6 o si las ráfagas llegan al criterio del NWS. Sin
    viento sostenido no hay categoría; sin ráfagas, se decide solo con el sostenido.
    """
    if kmh is None:
        return None
    if kmh >= t.wind_strong_min_kmh or (gust_kmh is not None and gust_kmh >= t.wind_gust_strong_min_kmh):
        return "Fuerte"
    if kmh >= t.wind_moderate_min_kmh:
        return "Moderado"
    return "Leve"


def has_snow(cm: float | None, t: WeatherThresholds) -> bool | None:
    return None if cm is None else cm >= t.snow_min_cm


def has_frost(temp_c: float | None, t: WeatherThresholds) -> bool | None:
    return None if temp_c is None else temp_c < t.frost_max_temp_c


def weather_description(precipitation: str, wind: str, snow: bool, frost: bool) -> str:
    """'Lluvia moderada, viento fuerte, con nieve' (para leer los resultados sin decodificar)."""
    rain = "Sin lluvia" if precipitation == "Sin lluvia" else f"Lluvia {precipitation.lower()}"
    parts = [rain, f"viento {wind.lower()}"]
    if snow:
        parts.append("con nieve")
    if frost:
        parts.append("con helada")
    return ", ".join(parts)


def weather_members() -> list[tuple[str, int, str, int, bool, bool, str]]:
    """Las 48 combinaciones de dim_weather (sin el miembro "Sin dato").

    (precipitation_category, precipitation_order, wind_category, wind_order, has_snow, has_frost, description)
    """
    return [
        (p, pi, w, wi, s, f, weather_description(p, w, s, f))
        for (pi, p), (wi, w), s, f in product(
            enumerate(PRECIPITATION_CATEGORIES, 1), enumerate(WIND_CATEGORIES, 1), (False, True), (False, True)
        )
    ]


# --- SQL ---------------------------------------------------------------------

def precipitation_category_sql(col: str, t: WeatherThresholds) -> str:
    return (f"CASE WHEN {col} IS NULL THEN NULL WHEN {col} < {t.rain_min_mm} THEN 'Sin lluvia' "
            f"WHEN {col} < {t.rain_moderate_min_mm} THEN 'Leve' "
            f"WHEN {col} <= {t.rain_heavy_min_mm} THEN 'Moderada' ELSE 'Fuerte' END")


def wind_category_sql(col: str, gust_col: str, t: WeatherThresholds) -> str:
    return (f"CASE WHEN {col} IS NULL THEN NULL "
            f"WHEN {col} >= {t.wind_strong_min_kmh} OR coalesce({gust_col} >= {t.wind_gust_strong_min_kmh}, false) "
            f"THEN 'Fuerte' WHEN {col} >= {t.wind_moderate_min_kmh} THEN 'Moderado' ELSE 'Leve' END")


def _array(values: Sequence[str]) -> str:
    return "array(" + ", ".join(tables.sql_string(v) for v in values) + ")"


def dim_date_sql(first: date, last: date, holiday_calendar: str) -> str:
    """Un día por fila entre first y last (inclusive). day_of_week: 1 = lunes ... 7 = domingo.

    holiday_calendar es la vista de holiday_calendar_sql para el mismo rango.
    """
    return f"""
SELECT
  CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
  d AS full_date,
  year(d) AS year,
  quarter(d) AS quarter,
  month(d) AS month,
  element_at({_array(MONTH_NAMES)}, month(d)) AS month_name,
  day(d) AS day_of_month,
  weekday(d) + 1 AS day_of_week,
  element_at({_array(DAY_NAMES)}, weekday(d) + 1) AS day_name,
  weekday(d) >= 5 AS is_weekend,
  weekofyear(d) AS week_of_year,
  dayofyear(d) AS day_of_year,
  hc.holiday_name IS NOT NULL AS is_holiday,
  hc.holiday_name,
  hc.days_to_nearest_holiday
FROM (SELECT explode(sequence(DATE'{first.isoformat()}', DATE'{last.isoformat()}', INTERVAL 1 DAY)) AS d) days
LEFT JOIN {holiday_calendar} hc ON hc.calendar_date = days.d
"""


def dim_airline_sql(airlines: str) -> str:
    return f"""
SELECT xxhash64(airline_code) AS airline_key, airline_code, airline_name FROM {airlines}
UNION ALL
SELECT {UNKNOWN_KEY}, 'N/D', 'Desconocida'
"""


def dim_airport_sql(airports: str, weather_airports: str, top_n: int) -> str:
    return f"""
SELECT
  xxhash64(a.iata_code) AS airport_key, a.iata_code, a.airport_name, a.city, a.state, a.country,
  a.latitude, a.longitude,
  w.rank AS origin_flights_rank,
  coalesce(w.rank <= {int(top_n)}, false) AS has_weather
FROM {airports} a
LEFT JOIN {weather_airports} w ON w.iata_code = a.iata_code
UNION ALL
SELECT {UNKNOWN_KEY}, 'N/D', 'Desconocido', NULL, NULL, NULL, NULL, NULL, NULL, false
"""


def dim_weather_sql(members_view: str) -> str:
    return f"""
SELECT
  xxhash64(concat_ws('|', precipitation_category, wind_category, CAST(has_snow AS STRING),
                     CAST(has_frost AS STRING))) AS weather_key,
  precipitation_category, precipitation_order, wind_category, wind_order, has_snow, has_frost,
  description, true AS is_known
FROM {members_view}
UNION ALL
SELECT {UNKNOWN_KEY}, '{NO_DATA}', 0, '{NO_DATA}', 0, NULL, NULL, '{NO_DATA}', false
"""


def fact_sql(
    *,
    flights: str,
    weather_hourly: str,
    weather_airports: str,
    dim_airline: str,
    dim_airport: str,
    dim_weather: str,
    start: date,
    end: date,
    top_n: int,
    delay_threshold: int,
    thresholds: WeatherThresholds,
    batch_id: str,
) -> str:
    """Vuelos de silver del rango [start, end] con las claves de sus dimensiones."""
    t = thresholds
    reasons = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in CANCELLATION_REASONS.items())
    return f"""
WITH f AS (
  SELECT * FROM {flights}
  WHERE flight_date BETWEEN DATE'{start.isoformat()}' AND DATE'{end.isoformat()}'
),
wx AS (
  -- Clima del origen a la hora de salida redondeada hacia abajo, solo para los N orígenes elegidos
  SELECT f.*,
    {precipitation_category_sql('w.precipitation', t)} AS _precipitation_category,
    {wind_category_sql('w.wind_speed_10m', 'w.wind_gusts_10m', t)} AS _wind_category,
    w.snowfall >= {t.snow_min_cm} AS _has_snow,
    w.temperature_2m < {t.frost_max_temp_c} AS _has_frost
  FROM f
  LEFT JOIN {weather_airports} wa ON wa.iata_code = f.origin_airport AND wa.rank <= {int(top_n)}
  LEFT JOIN {weather_hourly} w
    ON wa.iata_code IS NOT NULL
   AND w.iata_code = f.origin_airport
   AND w.weather_ts_local = f.scheduled_departure_hour_local
)
SELECT
  x.flight_id,
  CAST(date_format(x.flight_date, 'yyyyMMdd') AS INT) AS date_key,
  coalesce(al.airline_key, {UNKNOWN_KEY}) AS airline_key,
  coalesce(o.airport_key, {UNKNOWN_KEY}) AS origin_airport_key,
  coalesce(d.airport_key, {UNKNOWN_KEY}) AS destination_airport_key,
  coalesce(dw.weather_key, {UNKNOWN_KEY}) AS weather_key,
  x.airline_code, x.flight_number, x.tail_number, x.origin_airport, x.destination_airport,
  x.scheduled_departure_local,
  hour(x.scheduled_departure_local) AS scheduled_departure_hour,
  x.scheduled_arrival_hhmm,
  x.distance, x.scheduled_time, x.elapsed_time, x.air_time, x.taxi_out, x.taxi_in,
  x.departure_delay, x.arrival_delay,
  x.air_system_delay, x.security_delay, x.airline_delay, x.late_aircraft_delay, x.weather_delay,
  x.is_cancelled, x.is_diverted,
  NOT x.is_cancelled AND NOT x.is_diverted AS is_completed,
  CASE WHEN x.departure_delay IS NULL THEN NULL ELSE x.departure_delay >= {int(delay_threshold)} END
    AS is_departure_delayed_15,
  x.is_arrival_delayed_15,
  x.cancellation_reason,
  CASE x.cancellation_reason {reasons} END AS cancellation_reason_desc,
  '{batch_id}' AS _batch_id,
  current_timestamp() AS _processed_at
FROM wx x
LEFT JOIN {dim_airline} al ON al.airline_code = x.airline_code AND al.airline_key <> {UNKNOWN_KEY}
LEFT JOIN {dim_airport} o ON o.iata_code = x.origin_airport AND o.airport_key <> {UNKNOWN_KEY}
LEFT JOIN {dim_airport} d ON d.iata_code = x.destination_airport AND d.airport_key <> {UNKNOWN_KEY}
LEFT JOIN {dim_weather} dw
  ON dw.is_known
 AND dw.precipitation_category = x._precipitation_category
 AND dw.wind_category = x._wind_category
 AND dw.has_snow = x._has_snow
 AND dw.has_frost = x._has_frost
"""


def fact_checks_sql(fact: str, dim_date: str, dim_airline: str, dim_airport: str, dim_weather: str) -> str:
    """La tabla de hechos con una bandera por dimensión: ¿la clave existe en la dimensión?"""
    return f"""
SELECT f.*,
  dd.date_key IS NOT NULL AS _date_found,
  da.airline_key IS NOT NULL AS _airline_found,
  o.airport_key IS NOT NULL AS _origin_found,
  d.airport_key IS NOT NULL AS _destination_found,
  w.weather_key IS NOT NULL AS _weather_found,
  coalesce(o.has_weather, false) AS _origin_has_weather
FROM {fact} f
LEFT JOIN {dim_date} dd ON dd.date_key = f.date_key
LEFT JOIN {dim_airline} da ON da.airline_key = f.airline_key
LEFT JOIN {dim_airport} o ON o.airport_key = f.origin_airport_key
LEFT JOIN {dim_airport} d ON d.airport_key = f.destination_airport_key
LEFT JOIN {dim_weather} w ON w.weather_key = f.weather_key
"""


# --- controles de calidad -------------------------------------------------------

# Integridad referencial: error (no se publica una estrella con claves colgadas)
FACT_CHECKS: tuple[Check, ...] = (
    Check("fecha_en_dim_date", "NOT _date_found"),
    Check("aerolinea_en_dim_airline", "NOT _airline_found"),
    Check("origen_en_dim_airport", "NOT _origin_found"),
    Check("destino_en_dim_airport", "NOT _destination_found"),
    Check("clima_en_dim_weather", "NOT _weather_found"),
    Check("aerolinea_desconocida", f"airline_key = {UNKNOWN_KEY}", "warn"),
    Check("aeropuerto_desconocido",
          f"origin_airport_key = {UNKNOWN_KEY} OR destination_airport_key = {UNKNOWN_KEY}", "warn"),
    # Origen con clima pedido pero sin la hora en weather_hourly (o con una variable nula)
    Check("origen_con_clima_sin_dato", f"_origin_has_weather AND weather_key = {UNKNOWN_KEY}", "warn"),
)


def rows_match_result(fact_rows: int, silver_rows: int) -> CheckResult:
    """La estrella tiene exactamente un vuelo por cada vuelo de silver en el rango."""
    return CheckResult("filas_igual_a_silver", "error", abs(fact_rows - silver_rows), silver_rows)


# --- comentarios de Unity Catalog ------------------------------------------------

FACT_COMMENT = (
    "Gold A: hechos de vuelos programados de EE.UU. 2015 (incluye cancelados y desviados). Una fila "
    "por vuelo (flight_id). Claves a dim_date, dim_airline, dim_airport (origen y destino) y "
    "dim_weather (clima del origen a la hora de salida; -1 = Sin dato). Demoras en minutos."
)
FACT_COLUMNS = {
    "flight_id": "Clave del vuelo (la de silver.flights: xxhash64 de fecha, aerolínea, número, origen y salida)",
    "date_key": "Clave a dim_date (yyyymmdd de la fecha del vuelo)",
    "airline_key": "Clave a dim_airline (-1 = desconocida)",
    "origin_airport_key": "Clave a dim_airport en el rol de origen (-1 = desconocido)",
    "destination_airport_key": "Clave a dim_airport en el rol de destino (-1 = desconocido)",
    "weather_key": "Clave a dim_weather: clima del origen a la hora de salida programada (-1 = Sin dato)",
    "airline_code": "Código IATA de la aerolínea (dimensión degenerada, para leer sin join)",
    "flight_number": "Número de vuelo (dimensión degenerada)",
    "tail_number": "Matrícula del avión (dimensión degenerada; puede faltar)",
    "origin_airport": "Código IATA de origen (dimensión degenerada)",
    "destination_airport": "Código IATA de destino (dimensión degenerada)",
    "scheduled_departure_local": "Salida programada, hora del reloj del aeropuerto de origen",
    "scheduled_departure_hour": "Hora (0 a 23) de la salida programada",
    "scheduled_arrival_hhmm": "Llegada programada (HHMM, hora local del destino)",
    "distance": "Distancia (millas)",
    "scheduled_time": "Duración programada (min)",
    "elapsed_time": "Duración real (min); nula si cancelado o desviado",
    "air_time": "Tiempo en el aire (min)",
    "taxi_out": "Rodaje de salida (min)",
    "taxi_in": "Rodaje de llegada (min)",
    "departure_delay": "Retraso de salida (min; negativo = adelantado); nulo si no salió",
    "arrival_delay": "Retraso de llegada (min; negativo = adelantado); nulo si cancelado o desviado",
    "air_system_delay": "Minutos de demora atribuidos al sistema aéreo nacional",
    "security_delay": "Minutos de demora atribuidos a seguridad",
    "airline_delay": "Minutos de demora atribuidos a la aerolínea",
    "late_aircraft_delay": "Minutos de demora por llegada tarde del avión",
    "weather_delay": "Minutos de demora atribuidos al clima",
    "is_cancelled": "Vuelo cancelado",
    "is_diverted": "Vuelo desviado",
    "is_completed": "Ni cancelado ni desviado (tiene llegada)",
    "is_departure_delayed_15": "Salida con 15 min o más de retraso; nulo si no salió",
    "is_arrival_delayed_15": "Llegada con 15 min o más de retraso; nulo si cancelado o desviado",
    "cancellation_reason": "Motivo de cancelación: A, B, C o D",
    "cancellation_reason_desc": "Motivo de cancelación en palabras",
    "_batch_id": "Corrida de gold que escribió la fila",
    "_processed_at": "Momento en que se armó la fila",
}
DIM_DATE_COMMENT = (
    "Gold A: dimensión fecha, un día por fila. date_key = yyyymmdd. Incluye los feriados nacionales de "
    "EE.UU. (silver.holidays, F3, Nager.Date)."
)
DIM_DATE_COLUMNS = {
    "date_key": "Clave (yyyymmdd)",
    "full_date": "Fecha",
    "year": "Año",
    "quarter": "Trimestre (1 a 4)",
    "month": "Mes (1 a 12)",
    "month_name": "Nombre del mes",
    "day_of_month": "Día del mes",
    "day_of_week": "Día de la semana: 1 = lunes ... 7 = domingo",
    "day_name": "Nombre del día",
    "is_weekend": "Sábado o domingo",
    "week_of_year": "Semana ISO del año",
    "day_of_year": "Día del año (1 a 366)",
    "is_holiday": "Feriado nacional de EE.UU. en su fecha observada (silver.holidays, is_national)",
    "holiday_name": "Nombre del feriado nacional, en inglés como lo informa Nager.Date; nulo si no es feriado",
    "days_to_nearest_holiday": "Días al feriado nacional más cercano, antes o después (0 = es feriado)",
}
DIM_AIRLINE_COMMENT = "Gold A: dimensión aerolínea (desde silver.airlines). airline_key = -1: desconocida."
DIM_AIRLINE_COLUMNS = {
    "airline_key": "Clave (xxhash64 del código; -1 = desconocida)",
    "airline_code": "Código IATA",
    "airline_name": "Nombre",
}
DIM_AIRPORT_COMMENT = (
    "Gold A: dimensión aeropuerto (desde silver.airports), usada en dos roles: origen y destino. "
    "airport_key = -1: desconocido. has_weather marca los orígenes con clima (top N)."
)
DIM_AIRPORT_COLUMNS = {
    "airport_key": "Clave (xxhash64 del código IATA; -1 = desconocido)",
    "iata_code": "Código IATA",
    "airport_name": "Nombre",
    "city": "Ciudad",
    "state": "Estado (sigla)",
    "country": "País",
    "latitude": "Latitud",
    "longitude": "Longitud",
    "origin_flights_rank": "Puesto por cantidad de vuelos de origen en 2015 (silver.weather_airports)",
    "has_weather": "Tiene clima en Gold: está entre los N orígenes con más vuelos (la consigna pide 50)",
}
DIM_WEATHER_COMMENT = (
    "Gold A: dimensión de condiciones climáticas en el origen a la hora de salida (ERA5 vía Open-Meteo). "
    "48 combinaciones de categorías más 'Sin dato' (weather_key = -1: origen fuera del top N o sin "
    "dato). Umbrales en config/base.toml [gold]. Fuente: Zippenfenig, P. (2023), Open-Meteo.com "
    "Weather API; ERA5, Copernicus C3S."
)
DIM_WEATHER_COLUMNS = {
    "weather_key": "Clave (xxhash64 de la combinación de categorías; -1 = Sin dato)",
    "precipitation_category": "Precipitación de la hora anterior: Sin lluvia (< 0,1 mm), Leve (< 2,5), Moderada (2,5 a 7,6), Fuerte (> 7,6)",
    "precipitation_order": "Orden de la categoría de precipitación (para ordenar resultados)",
    "wind_category": "Viento a 10 m: Leve (sostenido < 20 km/h), Moderado (20 a 38), Fuerte (sostenido 39 o más, Beaufort 6, o ráfagas 74 km/h o más, criterio del NWS)",
    "wind_order": "Orden de la categoría de viento",
    "has_snow": "Nevó en la hora anterior (0,1 cm o más)",
    "has_frost": "Helada: temperatura bajo 0 °C",
    "description": "Descripción legible de la combinación",
    "is_known": "False solo para el miembro 'Sin dato'",
}


# --- Spark -------------------------------------------------------------------

@dataclass(frozen=True)
class StarTables:
    fact: str
    dim_date: str
    dim_airline: str
    dim_airport: str
    dim_weather: str

    def all(self) -> tuple[str, ...]:
        return (self.dim_date, self.dim_airline, self.dim_airport, self.dim_weather, self.fact)


def _date_bounds(spark: Any, flights: str) -> tuple[date, date]:
    """dim_date cubre los años completos de silver.flights (no solo el rango de la corrida)."""
    row = spark.sql(f"SELECT min(flight_date) AS lo, max(flight_date) AS hi FROM {flights}").collect()[0]
    if row["lo"] is None:
        raise RuntimeError(f"{flights} está vacía: no hay fechas para dim_date")
    return date(row["lo"].year, 1, 1), date(row["hi"].year, 12, 31)


def build_star(
    spark: Any,
    *,
    flights: str,
    airlines: str,
    airports: str,
    weather_hourly: str,
    weather_airports: str,
    holidays: str,
    holiday_country: str,
    target: StarTables,
    dq_table: str,
    start: date,
    end: date,
    batch_id: str,
    top_n: int,
    delay_threshold: int,
    thresholds: WeatherThresholds,
    reader_principal: str = "",
    catalog: str = "",
    gold_schema: str = "",
    dry_run: bool = False,
) -> list[CheckResult]:
    """Arma dimensiones y hechos, controla todo y recién entonces escribe.

    Las dimensiones se reemplazan completas (son chicas); los hechos, solo en [start, end].
    """
    first, last = _date_bounds(spark, flights)
    holidays_coverage = build_holiday_calendar(
        spark, holidays=holidays, country_code=holiday_country, first=first, last=last, view="_holiday_calendar")
    spark.sql(dim_date_sql(first, last, "_holiday_calendar")).createOrReplaceTempView("_dim_date")
    spark.sql(dim_airline_sql(airlines)).createOrReplaceTempView("_dim_airline")
    spark.sql(dim_airport_sql(airports, weather_airports, top_n)).createOrReplaceTempView("_dim_airport")
    spark.createDataFrame(
        weather_members(),
        "precipitation_category string, precipitation_order int, wind_category string, wind_order int, "
        "has_snow boolean, has_frost boolean, description string",
    ).createOrReplaceTempView("_weather_members")
    spark.sql(dim_weather_sql("_weather_members")).createOrReplaceTempView("_dim_weather")

    fact = spark.sql(fact_sql(
        flights=flights, weather_hourly=weather_hourly, weather_airports=weather_airports,
        dim_airline="_dim_airline", dim_airport="_dim_airport", dim_weather="_dim_weather",
        start=start, end=end, top_n=top_n, delay_threshold=delay_threshold, thresholds=thresholds,
        batch_id=batch_id,
    ))
    fact.createOrReplaceTempView("_fact")

    dims = {
        target.dim_date: ("_dim_date", ("date_key",), ("full_date",)),
        target.dim_airline: ("_dim_airline", ("airline_key",), ("airline_code",)),
        target.dim_airport: ("_dim_airport", ("airport_key",), ("iata_code",)),
        target.dim_weather: ("_dim_weather", ("weather_key",), ()),
    }
    results: dict[str, list[CheckResult]] = {}
    for table, (view, key, natural_key) in dims.items():
        df = spark.table(view)
        # Clave subrogada única (detecta colisiones de xxhash64) y clave natural única
        res = count_failures(df, (), unique_key=key)
        if natural_key:
            res += count_failures(df, (), unique_key=natural_key)
        results[table] = res
    results[target.dim_date].append(holidays_coverage)

    checked = spark.sql(fact_checks_sql("_fact", "_dim_date", "_dim_airline", "_dim_airport", "_dim_weather"))
    fact_results = count_failures(checked, FACT_CHECKS, unique_key=("flight_id",))
    silver_rows = spark.sql(
        f"SELECT count(*) AS n FROM {flights} "
        f"WHERE flight_date BETWEEN DATE'{start.isoformat()}' AND DATE'{end.isoformat()}'"
    ).collect()[0]["n"]
    fact_results.append(rows_match_result(fact_results[0].total_rows, int(silver_rows)))
    results[target.fact] = fact_results

    no_weather = spark.sql(f"SELECT count_if(weather_key = {UNKNOWN_KEY}) AS n FROM _fact").collect()[0]["n"]
    print(f"  [clima] vuelos con 'Sin dato' (origen fuera del top {top_n} o sin hora): {no_weather:,}")

    if dry_run:
        for table, res in results.items():
            for r in res:
                print(f"  [calidad] {table} {r.check_name}: {r.failed_rows:,}/{r.total_rows:,} fallan ({r.severity})")
        print("  dry-run: no se escribió nada.")
        return [r for res in results.values() for r in res]

    for table, res in results.items():
        record_results(spark, res, table, dq_table, batch_id)
    for table, res in results.items():
        raise_if_blocking(res, table, dq_table)

    comments = {
        target.dim_date: (DIM_DATE_COMMENT, DIM_DATE_COLUMNS),
        target.dim_airline: (DIM_AIRLINE_COMMENT, DIM_AIRLINE_COLUMNS),
        target.dim_airport: (DIM_AIRPORT_COMMENT, DIM_AIRPORT_COLUMNS),
        target.dim_weather: (DIM_WEATHER_COMMENT, DIM_WEATHER_COLUMNS),
    }
    for table, (view, _, _) in dims.items():
        tables.overwrite(spark, spark.table(view), table, *comments[table])
    in_range = (f"date_key BETWEEN {int(start.strftime('%Y%m%d'))} AND {int(end.strftime('%Y%m%d'))}")
    tables.replace_where(spark, fact, target.fact, in_range, FACT_COMMENT, FACT_COLUMNS)

    if reader_principal:
        grant_read(spark, catalog, gold_schema, reader_principal)
    return [r for res in results.values() for r in res]


def grant_read_sql(catalog: str, gold_schema: str, principal: str) -> list[str]:
    """Lectura de gold para la cátedra (la consigna lo pide)."""
    p = f"`{principal}`"
    return [
        f"GRANT USE CATALOG ON CATALOG {catalog} TO {p}",
        f"GRANT USE SCHEMA, SELECT ON SCHEMA {catalog}.{gold_schema} TO {p}",
    ]


def grant_read(spark: Any, catalog: str, gold_schema: str, principal: str) -> None:
    for statement in grant_read_sql(catalog, gold_schema, principal):
        spark.sql(statement)
    print(f"  Lectura de {catalog}.{gold_schema} otorgada a {principal}")
