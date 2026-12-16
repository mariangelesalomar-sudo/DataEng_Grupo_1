"""Gold B: tabla de entrenamiento para predecir la demora de llegada (D26 a D32 en docs/decisiones.md).

Lee solo de silver y publica en gold:
- ml_flight_delay_training: una fila por vuelo completado (ni cancelado ni desviado) de los N
  orígenes con clima, con la variable objetivo, predictoras disponibles antes de la salida
  programada y la partición temporal (train / validation / test).
- ml_flight_delay_training_dictionary: el diccionario de datos (nombre, tipo, descripción, origen y
  momento de disponibilidad de cada columna).
- ml_flight_delay_training_exclusions: cuántas filas entran, cuántas se excluyen y por qué.

Decisiones:
- Momento de predicción: antes de la salida programada. Ninguna predictora usa la operación real,
  el estado final ni las causas de demora del propio vuelo; solo la variable objetivo sale de ahí.
- Clima: el del origen a la hora de salida redondeada hacia abajo, como en Gold A. La consigna
  pide suponer un pronóstico perfecto (los datos son de reanálisis): se declara en el informe.
- Historial: para un vuelo del día D, solo vuelos completados de D-30 a D-2 (config). Se resume
  por clave y día, y se suma con una ventana por rango de días que termina 2 días antes: el
  propio día y el anterior nunca entran (un vuelo de D-1 puede seguir en el aire).
- Congestión: cuenta todos los vuelos programados, incluidos los que después se cancelaron. El
  horario publicado se conoce antes; que se cancelaron, no.
- Feriados: los nacionales de silver.holidays, con el mismo calendario que dim_date (D37). Se
  publican con años de anticipación.
- El diccionario es la fuente única: genera los comentarios de Unity Catalog, la tabla del
  diccionario y el anexo del informe. Si la tabla tiene una columna sin documentar, o con otro
  tipo, la tarea falla antes de escribir.

La lógica pura (parámetros, partición, ventana, diccionario, SQL, embudo) se testea sin Spark;
build_ml_training corre en Databricks o con Databricks Connect.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

from .. import tables
from ..quality import Check, CheckResult, count_failures, raise_if_blocking, record_results
from .holiday_calendar import build_holiday_calendar
from .star import WeatherThresholds, precipitation_category_sql, wind_category_sql

SPLITS = ("train", "validation", "test")
# Con menos de 2 días, un vuelo de D-1 que todavía no aterrizó entraría en el historial de D
MIN_HISTORY_GAP_DAYS = 2

# Columnas de silver.flights que describen la operación real, el estado final o las causas de la
# demora (sección 2 de la consigna). Ninguna puede ser columna de Gold B: solo la variable
# objetivo se deriva de arrival_delay del propio vuelo.
OUTCOME_COLUMNS = frozenset({
    "departure_time_hhmm", "departure_delay", "taxi_out", "wheels_off_hhmm", "elapsed_time",
    "air_time", "wheels_on_hhmm", "taxi_in", "arrival_time_hhmm", "arrival_delay",
    "air_system_delay", "security_delay", "airline_delay", "late_aircraft_delay", "weather_delay",
    "is_cancelled", "is_diverted", "cancellation_reason", "is_arrival_delayed_15",
})


# --- parámetros -----------------------------------------------------------------

@dataclass(frozen=True)
class MlParams:
    train_end: date
    validation_end: date
    history_from_days: int
    history_to_days: int
    top_n: int
    delay_threshold: int

    def __post_init__(self) -> None:
        if self.train_end >= self.validation_end:
            raise ValueError("train_end_date tiene que ser anterior a validation_end_date")
        if self.history_to_days < MIN_HISTORY_GAP_DAYS:
            raise ValueError(
                f"history_to_days_before tiene que ser {MIN_HISTORY_GAP_DAYS} o más: un vuelo del día "
                "anterior puede seguir en el aire cuando sale el que se predice (fuga de información)"
            )
        if self.history_from_days < self.history_to_days:
            raise ValueError("history_from_days_before no puede ser menor que history_to_days_before")
        if self.top_n <= 0 or self.delay_threshold <= 0:
            raise ValueError("weather_top_n y delay_threshold_minutes tienen que ser positivos")

    @property
    def window_days(self) -> int:
        return self.history_from_days - self.history_to_days + 1

    @classmethod
    def from_config(cls, cfg: Mapping[str, Any]) -> MlParams:
        m = cfg["gold_ml"]
        return cls(
            train_end=date.fromisoformat(m["train_end_date"]),
            validation_end=date.fromisoformat(m["validation_end_date"]),
            history_from_days=int(m["history_from_days_before"]),
            history_to_days=int(m["history_to_days_before"]),
            top_n=int(cfg["gold"]["weather_top_n"]),
            delay_threshold=int(cfg["flights"]["delay_threshold_minutes"]),
        )


def split_for(flight_date: date, p: MlParams) -> str:
    """Partición temporal de un vuelo según su fecha."""
    if flight_date <= p.train_end:
        return "train"
    if flight_date <= p.validation_end:
        return "validation"
    return "test"


def history_window(flight_date: date, p: MlParams) -> tuple[date, date]:
    """Primer y último día (inclusive) cuyos vuelos entran en el historial de un vuelo del día D."""
    return flight_date - timedelta(days=p.history_from_days), flight_date - timedelta(days=p.history_to_days)


def history_window_days(flight_date: date, data_start: date, p: MlParams) -> int:
    """Días de la ventana que tienen datos (al principio del período la ventana está incompleta)."""
    first, last = history_window(flight_date, p)
    return max(0, (last - max(first, data_start)).days + 1)


# --- diccionario de datos ---------------------------------------------------------

ROLES = ("identificador", "particion", "objetivo", "predictora", "linaje")

# (nombre, columnas de la clave, de qué se calcula) en el orden en que aparecen en la tabla
HISTORY_KEYS: tuple[tuple[str, tuple[str, ...], str], ...] = (
    ("airline", ("airline_code",), "la aerolínea"),
    ("origin", ("origin_airport",), "el aeropuerto de origen"),
    ("destination", ("destination_airport",), "el aeropuerto de destino"),
    ("route", ("origin_airport", "destination_airport"), "la ruta (origen y destino)"),
    ("origin_hour", ("origin_airport", "scheduled_departure_hour"), "el origen en la misma hora de salida programada"),
    ("flight_number", ("airline_code", "flight_number"), "el mismo vuelo (aerolínea y número)"),
)

WEATHER_COLUMNS = (
    "origin_temperature_c", "origin_precipitation_mm", "origin_snowfall_cm",
    "origin_wind_speed_kmh", "origin_wind_gusts_kmh", "origin_cloud_cover_pct",
)


@dataclass(frozen=True)
class Column:
    name: str
    data_type: str  # tipo de Spark tal como lo muestra simpleString(): int, bigint, double, string...
    role: str
    group: str
    description: str
    source: str
    available_at: str

    @property
    def is_predictor(self) -> bool:
        return self.role == "predictora"

    def comment(self) -> str:
        """Comentario de la columna en Unity Catalog."""
        return f"{self.description}. Origen: {self.source}. Disponible: {self.available_at}."


def dictionary(p: MlParams) -> tuple[Column, ...]:
    """Las columnas de ml_flight_delay_training, en orden. Es la fuente única de la documentación."""
    schedule = "Antes de la salida: horario publicado"
    calendar = "Antes de la salida: calendario"
    holidays_known = "Antes de la salida: calendario de feriados, publicado con años de anticipación"
    holidays_src = "silver.holidays (F3, Nager.Date): solo feriados nacionales, en su fecha observada"
    forecast = "Antes de la salida: supuesto de pronóstico perfecto (dato de reanálisis de la hora de salida)"
    history = f"Antes de la salida: vuelos de D-{p.history_from_days} a D-{p.history_to_days}, ya aterrizados"
    not_predictor = "No es predictora"
    f, wx = "silver.flights (F1)", "silver.weather_hourly (F2, Open-Meteo, ERA5)"
    hist_src = f"Derivada de silver.flights: vuelos completados de D-{p.history_from_days} a D-{p.history_to_days}"
    congestion_src = "Derivada de silver.flights: todos los vuelos programados, incluidos los que después se cancelaron"

    def c(name: str, data_type: str, role: str, group: str, description: str, source: str, available_at: str) -> Column:
        return Column(name, data_type, role, group, description, source, available_at)

    def pred(name: str, data_type: str, group: str, description: str, source: str, available_at: str) -> Column:
        return c(name, data_type, "predictora", group, description, source, available_at)

    cols = [
        c("flight_id", "bigint", "identificador", "Identificación",
          "Clave del vuelo (la misma de silver.flights y gold.fact_flights)", f, not_predictor),
        c("flight_date", "date", "identificador", "Identificación",
          "Fecha del vuelo (reloj del origen); ordena la partición temporal", f, not_predictor),
        c("scheduled_departure_local", "timestamp_ntz", "identificador", "Identificación",
          "Salida programada (reloj del origen): el momento de la predicción", f, not_predictor),
        c("split", "string", "particion", "Partición",
          f"Partición temporal: train (hasta {p.train_end.isoformat()}), validation (hasta "
          f"{p.validation_end.isoformat()}) o test (el resto)",
          "Derivada de flight_date y config [gold_ml]", not_predictor),
        c("label_arrival_delayed_15", "int", "objetivo", "Objetivo",
          f"1 si el vuelo llegó con {p.delay_threshold} min o más de retraso; 0 si no",
          "silver.flights.arrival_delay del propio vuelo",
          "Después de la llegada: es lo que se predice"),
        pred("month", "int", "Calendario", "Mes (1 a 12)", "Derivada de flight_date", calendar),
        pred("day_of_month", "int", "Calendario", "Día del mes", "Derivada de flight_date", calendar),
        pred("day_of_week", "int", "Calendario", "Día de la semana: 1 = lunes ... 7 = domingo",
             "Derivada de flight_date", calendar),
        pred("week_of_year", "int", "Calendario", "Semana ISO del año", "Derivada de flight_date", calendar),
        pred("is_weekend", "boolean", "Calendario", "Sábado o domingo", "Derivada de flight_date", calendar),
        pred("is_holiday", "boolean", "Calendario", "Feriado nacional de EE.UU.", holidays_src, holidays_known),
        pred("days_to_nearest_holiday", "int", "Calendario",
             "Días al feriado nacional más cercano, antes o después (0 = es feriado)", holidays_src, holidays_known),
        pred("airline_code", "string", "Ruta y programación", "Código IATA de la aerolínea", f, schedule),
        pred("origin_airport", "string", "Ruta y programación", "Código IATA del aeropuerto de origen", f, schedule),
        pred("destination_airport", "string", "Ruta y programación", "Código IATA del aeropuerto de destino", f, schedule),
        pred("route", "string", "Ruta y programación", "Ruta: origen-destino (por ejemplo ATL-LGA)",
             "Derivada de silver.flights", schedule),
        pred("distance", "int", "Ruta y programación", "Distancia (millas)", f, schedule),
        pred("scheduled_time", "int", "Ruta y programación", "Duración programada (min)", f, schedule),
        pred("scheduled_departure_hour", "int", "Ruta y programación",
             "Hora de salida programada (0 a 23, reloj del origen)", f, schedule),
        pred("scheduled_arrival_hour", "int", "Ruta y programación",
             "Hora de llegada programada (0 a 23, reloj del destino)", f, schedule),
        pred("crosses_midnight", "boolean", "Ruta y programación",
             "La hora de llegada programada es menor que la de salida: el vuelo cruza la medianoche "
             "(aproximado: compara relojes de husos horarios distintos)",
             "Derivada de silver.flights", schedule),
        pred("origin_departures_same_hour", "int", "Congestión programada",
             "Salidas programadas desde el mismo origen en la misma hora", congestion_src, schedule),
        pred("origin_departures_same_day", "int", "Congestión programada",
             "Salidas programadas desde el mismo origen el mismo día", congestion_src, schedule),
        pred("origin_temperature_c", "double", "Clima en el origen",
             "Temperatura a 2 m (°C) a la hora de salida", wx, forecast),
        pred("origin_precipitation_mm", "double", "Clima en el origen",
             "Precipitación (mm) acumulada en la hora anterior a la hora de salida", wx, forecast),
        pred("origin_snowfall_cm", "double", "Clima en el origen",
             "Nieve (cm) acumulada en la hora anterior a la hora de salida", wx, forecast),
        pred("origin_wind_speed_kmh", "double", "Clima en el origen",
             "Viento sostenido a 10 m (km/h) a la hora de salida", wx, forecast),
        pred("origin_wind_gusts_kmh", "double", "Clima en el origen",
             "Ráfagas a 10 m (km/h), máximo de la hora anterior a la hora de salida", wx, forecast),
        pred("origin_cloud_cover_pct", "double", "Clima en el origen", "Nubosidad total (%)", wx, forecast),
        pred("origin_precipitation_category", "string", "Clima en el origen",
             "Categoría de precipitación de Gold A (D23): Sin lluvia, Leve, Moderada o Fuerte",
             f"Derivada de {wx} con los umbrales de config [gold]", forecast),
        pred("origin_wind_category", "string", "Clima en el origen",
             "Categoría de viento de Gold A (D23, con ráfagas): Leve, Moderado o Fuerte",
             f"Derivada de {wx} con los umbrales de config [gold]", forecast),
        pred("origin_has_snow", "boolean", "Clima en el origen",
             "Nevó en la hora anterior (umbral de Gold A, D23)",
             f"Derivada de {wx} con los umbrales de config [gold]", forecast),
        pred("origin_has_frost", "boolean", "Clima en el origen",
             "Helada: temperatura bajo el umbral de Gold A (D23)",
             f"Derivada de {wx} con los umbrales de config [gold]", forecast),
    ]
    window = f"de D-{p.history_from_days} a D-{p.history_to_days}"
    for name, _, what in HISTORY_KEYS:
        cols.append(pred(
            f"hist_{name}_delay_rate", "double", "Historial",
            f"Proporción de vuelos completados de {what} {window} que llegaron con {p.delay_threshold} "
            "min o más de retraso; nula si no hubo vuelos", hist_src, history))
        cols.append(pred(
            f"hist_{name}_flights", "int", "Historial",
            f"Vuelos completados de {what} {window} (base de la proporción anterior)", hist_src, history))
    cols.append(pred(
        "hist_route_avg_arrival_delay", "double", "Historial",
        f"Retraso promedio de llegada (min) de la ruta {window}; nulo si no hubo vuelos", hist_src, history))
    cols.append(pred(
        "hist_window_days", "int", "Historial",
        f"Días de la ventana con datos (0 a {p.window_days}): al principio del período la historia está incompleta",
        "Derivada de flight_date y del primer día de silver.flights", history))
    cols.append(c("_batch_id", "string", "linaje", "Linaje", "Corrida de gold que escribió la fila",
                  "Parámetro de la tarea", not_predictor))
    cols.append(c("_processed_at", "timestamp", "linaje", "Linaje", "Momento en que se armó la fila",
                  "Proceso", not_predictor))
    return tuple(cols)


def schema_problems(fields: Sequence[tuple[str, str]], columns: Sequence[Column]) -> list[str]:
    """Diferencias entre la tabla armada (nombre, tipo) y el diccionario. Vacía = coinciden."""
    problems = []
    built = [name for name, _ in fields]
    documented = [col.name for col in columns]
    for name in built:
        if name not in documented:
            problems.append(f"{name}: está en la tabla pero no en el diccionario")
    for name in documented:
        if name not in built:
            problems.append(f"{name}: está en el diccionario pero no en la tabla")
    if not problems and built != documented:
        problems.append("las columnas no están en el orden del diccionario")
    types = {col.name: col.data_type for col in columns}
    for name, data_type in fields:
        if name in types and types[name] != data_type:
            problems.append(f"{name}: tipo {data_type} en la tabla, {types[name]} en el diccionario")
    return problems


def dictionary_markdown(p: MlParams) -> str:
    """El diccionario como tabla Markdown, para el anexo del informe (docs/gold_b_diccionario.md)."""
    lines = [
        "# Diccionario de datos de Gold B: `gold.ml_flight_delay_training`",
        "",
        "Generado desde `src/tpi_vuelos/gold/ml_training.py` (función `dictionary`), la misma fuente que los",
        "comentarios de Unity Catalog y la tabla `gold.ml_flight_delay_training_dictionary`. No editar a mano:",
        "un test verifica que este archivo coincida con el código (ver el README para regenerarlo).",
        "",
        "| # | Columna | Tipo | Rol | Grupo | Descripción | Origen | Disponible |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for i, col in enumerate(dictionary(p), 1):
        lines.append(
            f"| {i} | `{col.name}` | {col.data_type} | {col.role} | {col.group} | {col.description} | "
            f"{col.source} | {col.available_at} |"
        )
    return "\n".join(lines) + "\n"


# --- SQL ---------------------------------------------------------------------------

def _d(value: date) -> str:
    return f"DATE'{value.isoformat()}'"


def scope_sql(
    *, flights: str, weather_hourly: str, weather_airports: str, start: date, end: date, p: MlParams
) -> str:
    """Vuelos de silver del rango con el clima del origen y el motivo de exclusión (nulo = entra).

    Los motivos se evalúan en orden: el primero que aplica es el que se registra.
    """
    return f"""
SELECT f.*,
  w.temperature_2m, w.precipitation, w.snowfall, w.wind_speed_10m, w.wind_gusts_10m, w.cloud_cover,
  CASE
    WHEN f.is_cancelled THEN 'cancelado'
    WHEN f.is_diverted THEN 'desviado'
    WHEN f.arrival_delay IS NULL THEN 'sin_demora_de_llegada'
    WHEN wa.iata_code IS NULL THEN 'origen_sin_clima'
    WHEN w.iata_code IS NULL THEN 'sin_clima_en_la_hora'
  END AS _exclusion_reason
FROM {flights} f
LEFT JOIN {weather_airports} wa ON wa.iata_code = f.origin_airport AND wa.rank <= {int(p.top_n)}
LEFT JOIN {weather_hourly} w
  ON wa.iata_code IS NOT NULL
 AND w.iata_code = f.origin_airport
 AND w.weather_ts_local = f.scheduled_departure_hour_local
WHERE f.flight_date BETWEEN {_d(start)} AND {_d(end)}
"""


def _history_ctes(p: MlParams) -> str:
    """Por cada clave: un resumen por día y una ventana de D-from a D-to sobre esos resúmenes.

    RANGE cuenta días de calendario (no filas): un día sin vuelos no corre la ventana. El día de
    la fila (D) y los anteriores a D-to quedan afuera del marco, así que nunca entran el propio
    vuelo ni los de D-1.
    """
    ctes = []
    for name, key, _ in HISTORY_KEYS:
        cols = ", ".join(key)
        ctes.append(f"""h_{name}_day AS (
  SELECT {cols}, unix_date(flight_date) AS day_number, count(*) AS n,
    sum(CASE WHEN arrival_delay >= {int(p.delay_threshold)} THEN 1 ELSE 0 END) AS delayed,
    sum(arrival_delay) AS delay_sum
  FROM hist_src
  GROUP BY {cols}, flight_date
),
h_{name} AS (
  SELECT {cols}, day_number,
    sum(n) OVER w AS n, sum(delayed) OVER w AS delayed, sum(delay_sum) OVER w AS delay_sum
  FROM h_{name}_day
  WINDOW w AS (PARTITION BY {cols} ORDER BY day_number
               RANGE BETWEEN {int(p.history_from_days)} PRECEDING AND {int(p.history_to_days)} PRECEDING)
)""")
    return ",\n".join(ctes)


def _history_select() -> str:
    parts = []
    for name, _, _ in HISTORY_KEYS:
        parts.append(f"CASE WHEN h_{name}.n > 0 THEN h_{name}.delayed / h_{name}.n END AS hist_{name}_delay_rate")
        parts.append(f"CAST(coalesce(h_{name}.n, 0) AS INT) AS hist_{name}_flights")
    parts.append("CASE WHEN h_route.n > 0 THEN h_route.delay_sum / h_route.n END AS hist_route_avg_arrival_delay")
    return ",\n  ".join(parts)


def _history_joins() -> str:
    joins = []
    for name, key, _ in HISTORY_KEYS:
        on = " AND ".join(f"h_{name}.{k} = pop.{k}" for k in key)
        joins.append(f"LEFT JOIN h_{name} ON {on} AND h_{name}.day_number = unix_date(pop.flight_date)")
    return "\n".join(joins)


def training_sql(
    *,
    scope_view: str,
    flights: str,
    holiday_calendar: str,
    start: date,
    end: date,
    data_start: date,
    p: MlParams,
    thresholds: WeatherThresholds,
    batch_id: str,
) -> str:
    """La tabla de entrenamiento: población del rango + calendario, ruta, congestión, clima e historial.

    scope_view es la vista de scope_sql y holiday_calendar, la de holiday_calendar_sql para [start, end].
    El historial lee silver desde D-from del primer día del rango.
    """
    t = thresholds
    history_start = start - timedelta(days=p.history_from_days)
    return f"""
WITH pop AS (
  SELECT *, hour(scheduled_departure_local) AS scheduled_departure_hour
  FROM {scope_view}
  WHERE _exclusion_reason IS NULL
),
hist_src AS (
  -- Vuelos ya terminados que pueden formar el historial (solo se suman los de D-from a D-to)
  SELECT airline_code, flight_number, origin_airport, destination_airport,
    hour(scheduled_departure_local) AS scheduled_departure_hour, flight_date, arrival_delay
  FROM {flights}
  WHERE flight_date BETWEEN {_d(history_start)} AND {_d(end)}
    AND NOT is_cancelled AND NOT is_diverted AND arrival_delay IS NOT NULL
),
{_history_ctes(p)},
dep_hour AS (
  SELECT origin_airport, scheduled_departure_hour_local, count(*) AS n
  FROM {flights} WHERE flight_date BETWEEN {_d(start)} AND {_d(end)}
  GROUP BY origin_airport, scheduled_departure_hour_local
),
dep_day AS (
  SELECT origin_airport, flight_date, count(*) AS n
  FROM {flights} WHERE flight_date BETWEEN {_d(start)} AND {_d(end)}
  GROUP BY origin_airport, flight_date
)
SELECT
  pop.flight_id,
  pop.flight_date,
  pop.scheduled_departure_local,
  CASE WHEN pop.flight_date <= {_d(p.train_end)} THEN 'train'
       WHEN pop.flight_date <= {_d(p.validation_end)} THEN 'validation'
       ELSE 'test' END AS split,
  CAST(pop.arrival_delay >= {int(p.delay_threshold)} AS INT) AS label_arrival_delayed_15,
  month(pop.flight_date) AS month,
  day(pop.flight_date) AS day_of_month,
  weekday(pop.flight_date) + 1 AS day_of_week,
  weekofyear(pop.flight_date) AS week_of_year,
  weekday(pop.flight_date) >= 5 AS is_weekend,
  hc.holiday_name IS NOT NULL AS is_holiday,
  hc.days_to_nearest_holiday,
  pop.airline_code,
  pop.origin_airport,
  pop.destination_airport,
  concat(pop.origin_airport, '-', pop.destination_airport) AS route,
  pop.distance,
  pop.scheduled_time,
  pop.scheduled_departure_hour,
  CAST((pop.scheduled_arrival_hhmm DIV 100) % 24 AS INT) AS scheduled_arrival_hour,
  pop.scheduled_arrival_hhmm < pop.scheduled_departure_hhmm AS crosses_midnight,
  CAST(dep_hour.n AS INT) AS origin_departures_same_hour,
  CAST(dep_day.n AS INT) AS origin_departures_same_day,
  pop.temperature_2m AS origin_temperature_c,
  pop.precipitation AS origin_precipitation_mm,
  pop.snowfall AS origin_snowfall_cm,
  pop.wind_speed_10m AS origin_wind_speed_kmh,
  pop.wind_gusts_10m AS origin_wind_gusts_kmh,
  pop.cloud_cover AS origin_cloud_cover_pct,
  {precipitation_category_sql('pop.precipitation', t)} AS origin_precipitation_category,
  {wind_category_sql('pop.wind_speed_10m', 'pop.wind_gusts_10m', t)} AS origin_wind_category,
  pop.snowfall >= {t.snow_min_cm} AS origin_has_snow,
  pop.temperature_2m < {t.frost_max_temp_c} AS origin_has_frost,
  {_history_select()},
  CAST(greatest(0, datediff(date_sub(pop.flight_date, {int(p.history_to_days)}),
                            greatest(date_sub(pop.flight_date, {int(p.history_from_days)}), {_d(data_start)})) + 1)
       AS INT) AS hist_window_days,
  {tables.sql_string(batch_id)} AS _batch_id,
  current_timestamp() AS _processed_at
FROM pop
{_history_joins()}
LEFT JOIN dep_hour
  ON dep_hour.origin_airport = pop.origin_airport
 AND dep_hour.scheduled_departure_hour_local = pop.scheduled_departure_hour_local
LEFT JOIN dep_day ON dep_day.origin_airport = pop.origin_airport AND dep_day.flight_date = pop.flight_date
LEFT JOIN {holiday_calendar} hc ON hc.calendar_date = pop.flight_date
"""



# --- registro de exclusiones ----------------------------------------------------------

# Motivos de exclusión de scope_sql, en el orden en que se evalúan
EXCLUSION_REASONS = (
    ("cancelado", "Vuelo cancelado: no tiene llegada, no se sabe si habría llegado demorado"),
    ("desviado", "Vuelo desviado: no llegó al destino programado"),
    ("sin_demora_de_llegada", "Completado pero sin demora de llegada registrada: falta la variable objetivo"),
    ("origen_sin_clima", "Origen fuera de los {top_n} aeropuertos con más vuelos (la consigna pide clima solo para ellos)"),
    ("sin_clima_en_la_hora", "Origen con clima, pero sin la hora de salida en silver.weather_hourly"),
)


@dataclass(frozen=True)
class FunnelRow:
    step: int
    kind: str  # cuarentena_silver | entrada | excluida | incluida
    reason: str
    description: str
    rows: int


def funnel(
    in_scope: int,
    reason_counts: Mapping[str | None, int],
    quarantine_counts: Mapping[str, int],
    p: MlParams,
) -> list[FunnelRow]:
    """Cuántas filas entran, cuántas se excluyen y por qué, de silver a Gold B.

    reason_counts: filas del rango por motivo de exclusión (None = entran a la tabla).
    quarantine_counts: filas que ya habían quedado en silver.flights_quarantine (no llegan a silver.flights).
    """
    rows = [
        FunnelRow(0, "cuarentena_silver", reason,
                  f"Quedó en silver.flights_quarantine ({reason}): no llega a silver.flights", n)
        for reason, n in sorted(quarantine_counts.items())
    ]
    rows.append(FunnelRow(1, "entrada", "vuelos_en_silver", "Vuelos programados del rango en silver.flights", in_scope))
    for step, (reason, text) in enumerate(EXCLUSION_REASONS, 2):
        rows.append(FunnelRow(step, "excluida", reason, text.format(top_n=p.top_n), int(reason_counts.get(reason, 0))))
    rows.append(FunnelRow(len(EXCLUSION_REASONS) + 2, "incluida", "poblacion",
                          "Vuelos en ml_flight_delay_training", int(reason_counts.get(None, 0))))
    return rows


def funnel_result(rows: Sequence[FunnelRow]) -> CheckResult:
    """Las filas que entran son exactamente las excluidas más las incluidas (nada se pierde en silencio)."""
    entered = sum(r.rows for r in rows if r.kind == "entrada")
    accounted = sum(r.rows for r in rows if r.kind in ("excluida", "incluida"))
    return CheckResult("embudo_cuadra", "error", abs(entered - accounted), entered)


def rows_match_result(training_rows: int, population: int) -> CheckResult:
    """La tabla tiene una fila por vuelo de la población (los joins no duplican ni pierden vuelos)."""
    return CheckResult("filas_igual_a_poblacion", "error", abs(training_rows - population), population)


# --- controles de calidad ------------------------------------------------------------

def _any(template: str, columns: Sequence[str]) -> str:
    return " OR ".join(template.format(c=c) for c in columns)


_RATES = tuple(f"hist_{name}_delay_rate" for name, _, _ in HISTORY_KEYS)
_COUNTS = tuple(f"hist_{name}_flights" for name, _, _ in HISTORY_KEYS)

TRAINING_CHECKS: tuple[Check, ...] = (
    Check("objetivo_valido", "label_arrival_delayed_15 IS NULL OR label_arrival_delayed_15 NOT IN (0, 1)"),
    Check("particion_valida", "split IS NULL OR split NOT IN ('train', 'validation', 'test')"),
    # La población exige clima: un nulo acá es un error de silver, no un dato faltante a imputar
    Check("clima_completo", _any("{c} IS NULL", WEATHER_COLUMNS)),
    Check("tasas_historicas_entre_0_y_1", _any("coalesce({c} < 0 OR {c} > 1, false)", _RATES)),
    Check("tasa_nula_solo_sin_vuelos", " OR ".join(
        f"({rate} IS NULL) <> ({count} = 0)" for rate, count in zip(_RATES, _COUNTS))),
    Check("ventana_de_historial_valida", "hist_window_days IS NULL OR hist_window_days < 0"),
    Check("feriados_completos", "days_to_nearest_holiday IS NULL OR days_to_nearest_holiday < 0"),
    # Avisos: cuántas filas tienen historial vacío (principio del período, rutas o vuelos nuevos)
    Check("ruta_sin_historial", "hist_route_flights = 0", "warn"),
    Check("vuelo_sin_historial", "hist_flight_number_flights = 0", "warn"),
    Check("programacion_incompleta", "scheduled_time IS NULL OR scheduled_arrival_hour IS NULL", "warn"),
)


# --- comentarios de Unity Catalog ------------------------------------------------

def training_comment(p: MlParams) -> str:
    return (
        f"Gold B: entrenamiento para predecir si un vuelo llega con {p.delay_threshold} min o más de retraso "
        f"(label_arrival_delayed_15). Una fila por vuelo completado (ni cancelado ni desviado) de los {p.top_n} "
        "orígenes con clima. Predictoras disponibles antes de la salida programada; el clima supone un "
        "pronóstico perfecto (reanálisis ERA5 vía Open-Meteo). Historial de D-"
        f"{p.history_from_days} a D-{p.history_to_days}. split temporal: train hasta {p.train_end.isoformat()}, "
        f"validation hasta {p.validation_end.isoformat()}, test el resto. Diccionario en "
        "ml_flight_delay_training_dictionary; filas excluidas en ml_flight_delay_training_exclusions."
    )


DICTIONARY_COMMENT = (
    "Gold B: diccionario de datos de ml_flight_delay_training. Una fila por columna: tipo, rol, grupo, "
    "descripción, origen y momento de disponibilidad. Generado desde el código (src/tpi_vuelos/gold/ml_training.py)."
)
DICTIONARY_COLUMNS = {
    "position": "Orden de la columna en la tabla",
    "column_name": "Nombre de la columna",
    "data_type": "Tipo de Spark",
    "role": "identificador, particion, objetivo, predictora o linaje",
    "feature_group": "Grupo: calendario, ruta y programación, congestión, clima, historial...",
    "description": "Qué contiene",
    "source": "De qué tabla o columna sale",
    "available_at": "Cuándo se conoce el dato respecto de la salida programada",
    "is_predictor": "Se puede usar como predictora",
}
EXCLUSIONS_COMMENT = (
    "Gold B: registro de cuántas filas entran a ml_flight_delay_training, cuántas se excluyen y por qué. "
    "Una fila por motivo y corrida (se agrega en cada corrida; usar el último _batch_id del rango)."
)
EXCLUSIONS_COLUMNS = {
    "_batch_id": "Corrida de gold",
    "start_date": "Primer día del rango de la corrida",
    "end_date": "Último día del rango de la corrida",
    "step": "Orden en el embudo: 0 cuarentena de silver, 1 entrada, 2 a 6 exclusiones, 7 incluidas",
    "kind": "cuarentena_silver, entrada, excluida o incluida",
    "reason": "Motivo",
    "description": "Motivo en palabras",
    "rows": "Cantidad de filas",
    "_processed_at": "Momento de la corrida",
}


# --- Spark ---------------------------------------------------------------------------

@dataclass(frozen=True)
class MlTables:
    training: str
    dictionary: str
    exclusions: str

    def all(self) -> tuple[str, ...]:
        return (self.training, self.dictionary, self.exclusions)


def _data_start(spark: Any, flights: str) -> date:
    """Primer día de silver.flights: antes no hay historia (define hist_window_days)."""
    row = spark.sql(f"SELECT min(flight_date) AS lo FROM {flights}").collect()[0]
    if row["lo"] is None:
        raise RuntimeError(f"{flights} está vacía: no hay vuelos para Gold B")
    return row["lo"]


def _quarantine_counts(spark: Any, quarantine: str, start: date, end: date) -> dict[str, int]:
    """Cuarentena de silver del rango (las fechas inválidas no tienen rango: se cuentan siempre, como en silver)."""
    if not quarantine or not spark.catalog.tableExists(quarantine):
        return {}
    rows = spark.sql(
        f"SELECT _quarantine_reason AS reason, count(*) AS n FROM {quarantine} "
        f"WHERE flight_date BETWEEN {_d(start)} AND {_d(end)} OR flight_date IS NULL GROUP BY 1"
    ).collect()
    return {r["reason"]: int(r["n"]) for r in rows}


def build_ml_training(
    spark: Any,
    *,
    flights: str,
    quarantine: str,
    weather_hourly: str,
    weather_airports: str,
    holidays: str,
    holiday_country: str,
    target: MlTables,
    dq_table: str,
    start: date,
    end: date,
    batch_id: str,
    params: MlParams,
    thresholds: WeatherThresholds,
    dry_run: bool = False,
) -> list[CheckResult]:
    """Arma la población y la tabla, controla todo y recién entonces escribe.

    La tabla se reemplaza solo en [start, end]; el diccionario, completo; el registro de
    exclusiones se agrega (una entrada por corrida). Deja las vistas _ml_scope y _ml_training.
    """
    from pyspark.sql import functions as F

    p = params
    columns = dictionary(p)
    spark.sql(scope_sql(
        flights=flights, weather_hourly=weather_hourly, weather_airports=weather_airports,
        start=start, end=end, p=p,
    )).createOrReplaceTempView("_ml_scope")
    holidays_coverage = build_holiday_calendar(
        spark, holidays=holidays, country_code=holiday_country, first=start, last=end, view="_ml_holiday_calendar")
    training = spark.sql(training_sql(
        scope_view="_ml_scope", flights=flights, holiday_calendar="_ml_holiday_calendar", start=start, end=end,
        data_start=_data_start(spark, flights), p=p, thresholds=thresholds, batch_id=batch_id,
    ))
    training.createOrReplaceTempView("_ml_training")

    # El diccionario manda: una columna sin documentar (o con otro tipo) es un error de código
    problems = schema_problems([(f.name, f.dataType.simpleString()) for f in training.schema.fields], columns)
    if problems:
        raise ValueError("La tabla no coincide con el diccionario de Gold B: " + "; ".join(problems))

    reason_counts = {
        r["reason"]: int(r["n"]) for r in spark.sql(
            "SELECT _exclusion_reason AS reason, count(*) AS n FROM _ml_scope GROUP BY 1").collect()
    }
    rows = funnel(sum(reason_counts.values()), reason_counts, _quarantine_counts(spark, quarantine, start, end), p)
    for r in rows:
        print(f"  [embudo] {r.kind:<17} {r.reason:<28} {r.rows:>10,}")

    results = count_failures(training, TRAINING_CHECKS, unique_key=("flight_id",))
    results.append(funnel_result(rows))
    results.append(rows_match_result(results[0].total_rows, int(reason_counts.get(None, 0))))
    results.append(holidays_coverage)

    for s in spark.sql(
        "SELECT split, count(*) AS n, avg(label_arrival_delayed_15) AS positive_rate "
        "FROM _ml_training GROUP BY split ORDER BY min(flight_date)"
    ).collect():
        print(f"  [partición] {s['split']:<10} {s['n']:>10,} filas, {s['positive_rate'] * 100:.1f} % demorados")

    if dry_run:
        for r in results:
            print(f"  [calidad] {r.check_name}: {r.failed_rows:,}/{r.total_rows:,} fallan ({r.severity})")
        print("  dry-run: no se escribió nada.")
        return results

    record_results(spark, results, target.training, dq_table, batch_id)
    raise_if_blocking(results, target.training, dq_table)

    existed = spark.catalog.tableExists(target.training)
    in_range = f"flight_date BETWEEN {_d(start)} AND {_d(end)}"
    column_comments = {col.name: col.comment() for col in columns}
    tables.replace_where(spark, training, target.training, in_range, training_comment(p), column_comments)
    if existed:
        # replace_where comenta solo al crear: el diccionario puede haber cambiado desde entonces
        tables.comment(spark, target.training, training_comment(p), column_comments)

    dictionary_df = spark.createDataFrame(
        [(i, col.name, col.data_type, col.role, col.group, col.description, col.source, col.available_at,
          col.is_predictor) for i, col in enumerate(columns, 1)],
        "position int, column_name string, data_type string, role string, feature_group string, "
        "description string, source string, available_at string, is_predictor boolean",
    )
    tables.overwrite(spark, dictionary_df, target.dictionary, DICTIONARY_COMMENT, DICTIONARY_COLUMNS)

    exclusions_df = spark.createDataFrame(
        [(batch_id, start, end, r.step, r.kind, r.reason, r.description, r.rows) for r in rows],
        "_batch_id string, start_date date, end_date date, step int, kind string, reason string, "
        "description string, rows long",
    ).withColumn("_processed_at", F.current_timestamp())
    tables.append(spark, exclusions_df, target.exclusions, EXCLUSIONS_COMMENT, EXCLUSIONS_COLUMNS)
    return results
