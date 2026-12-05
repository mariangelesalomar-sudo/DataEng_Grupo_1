"""Diccionario de datos de gold.ml_flight_delay_training.

Se carga como tabla en Unity Catalog y como comentario de cada columna.
`availability` indica cuándo se conoce el dato respecto de la salida programada.
"""

from __future__ import annotations

BEFORE = "Antes de la salida programada"
PLAN = "Al publicarse el itinerario (días/semanas antes)"
WEATHER = "En la hora de salida (supuesto de pronóstico perfecto)"
HISTORY = "Antes del día del vuelo (ventana que termina el día anterior)"


def _hist(prefix: str, what: str) -> list[dict]:
    return [
        {
            "column": f"{prefix}_delay_rate_28d",
            "data_type": "double",
            "description": f"Proporción de llegadas con 15+ min de retraso de {what} en los 28 días previos; null sin historia",
            "origin": "Derivada de silver.flights (ARRIVAL_DELAY de días anteriores)",
            "availability": HISTORY,
            "role": "feature",
        },
        {
            "column": f"{prefix}_flights_28d",
            "data_type": "bigint",
            "description": f"Vuelos completados de {what} en los 28 días previos",
            "origin": "Derivada de silver.flights",
            "availability": HISTORY,
            "role": "feature",
        },
    ]


DICTIONARY: list[dict] = [
    {"column": "flight_id", "data_type": "bigint", "description": "Identificador del vuelo", "origin": "silver.flights", "availability": PLAN, "role": "id"},
    {"column": "flight_date", "data_type": "date", "description": "Fecha del vuelo", "origin": "F1 YEAR/MONTH/DAY", "availability": PLAN, "role": "id"},
    {"column": "month", "data_type": "int", "description": "Mes (1-12)", "origin": "F1 MONTH", "availability": PLAN, "role": "feature"},
    {"column": "day_of_month", "data_type": "int", "description": "Día del mes", "origin": "F1 DAY", "availability": PLAN, "role": "feature"},
    {"column": "day_of_week", "data_type": "int", "description": "Día de la semana (1 = lunes)", "origin": "F1 DAY_OF_WEEK", "availability": PLAN, "role": "feature"},
    {"column": "is_weekend", "data_type": "boolean", "description": "Sábado o domingo", "origin": "Derivada de F1 DAY_OF_WEEK", "availability": PLAN, "role": "feature"},
    {"column": "is_holiday", "data_type": "boolean", "description": "Feriado federal; null si no se cargó F3", "origin": "F3 Nager.Date", "availability": PLAN, "role": "feature"},
    {"column": "days_to_nearest_holiday", "data_type": "int", "description": "Días al feriado federal más cercano (pasado o futuro; el calendario de feriados se conoce de antemano)", "origin": "F3 Nager.Date", "availability": PLAN, "role": "feature"},
    {"column": "scheduled_departure_hour", "data_type": "int", "description": "Hora local de salida programada (0-23)", "origin": "F1 SCHEDULED_DEPARTURE", "availability": PLAN, "role": "feature"},
    {"column": "scheduled_arrival_hour", "data_type": "int", "description": "Hora local de llegada programada (0-23)", "origin": "F1 SCHEDULED_ARRIVAL", "availability": PLAN, "role": "feature"},
    {"column": "airline", "data_type": "string", "description": "Código IATA de la aerolínea", "origin": "F1 AIRLINE", "availability": PLAN, "role": "feature"},
    {"column": "origin_airport", "data_type": "string", "description": "Código IATA del aeropuerto de origen", "origin": "F1 ORIGIN_AIRPORT", "availability": PLAN, "role": "feature"},
    {"column": "destination_airport", "data_type": "string", "description": "Código IATA del aeropuerto de destino", "origin": "F1 DESTINATION_AIRPORT", "availability": PLAN, "role": "feature"},
    {"column": "distance", "data_type": "int", "description": "Distancia en millas", "origin": "F1 DISTANCE", "availability": PLAN, "role": "feature"},
    {"column": "scheduled_time", "data_type": "int", "description": "Duración programada en minutos", "origin": "F1 SCHEDULED_TIME", "availability": PLAN, "role": "feature"},
    {"column": "temperature_2m", "data_type": "double", "description": "Temperatura a 2 m en el origen (°C) a la hora de salida", "origin": "F2 Open-Meteo", "availability": WEATHER, "role": "feature"},
    {"column": "precipitation", "data_type": "double", "description": "Precipitación (mm) en la hora previa a la salida", "origin": "F2 Open-Meteo", "availability": WEATHER, "role": "feature"},
    {"column": "snowfall", "data_type": "double", "description": "Nieve (cm) en la hora previa a la salida", "origin": "F2 Open-Meteo", "availability": WEATHER, "role": "feature"},
    {"column": "wind_speed_10m", "data_type": "double", "description": "Viento a 10 m (km/h) a la hora de salida", "origin": "F2 Open-Meteo", "availability": WEATHER, "role": "feature"},
    {"column": "wind_gusts_10m", "data_type": "double", "description": "Ráfagas a 10 m (km/h) en la hora previa", "origin": "F2 Open-Meteo", "availability": WEATHER, "role": "feature"},
    {"column": "cloud_cover", "data_type": "double", "description": "Nubosidad total (%) a la hora de salida", "origin": "F2 Open-Meteo", "availability": WEATHER, "role": "feature"},
    *_hist("airline", "la aerolínea"),
    *_hist("origin", "el aeropuerto de origen"),
    *_hist("route", "la ruta origen-destino"),
    {"column": "label_arrival_delayed_15", "data_type": "int", "description": "Variable objetivo: 1 si ARRIVAL_DELAY >= 15", "origin": "F1 ARRIVAL_DELAY", "availability": "Después de la llegada (solo objetivo, nunca predictora)", "role": "target"},
    {"column": "split", "data_type": "string", "description": "Partición temporal: train / validation / test", "origin": "Derivada de flight_date y conf/pipeline.toml [ml]", "availability": PLAN, "role": "split"},
]


def dictionary_rows() -> list[tuple]:
    return [
        (d["column"], d["data_type"], d["description"], d["origin"], d["availability"], d["role"]) for d in DICTIONARY
    ]
