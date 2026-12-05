"""Categorías de clima para dim_weather. Umbrales en conf/pipeline.toml [weather_categories]."""

from __future__ import annotations

from typing import Mapping

from pyspark.sql import Column
from pyspark.sql import functions as F

NO_DATA = "Sin dato"

PRECIPITATION = ["Sin precipitación", "Leve", "Moderada", "Fuerte"]
WIND = ["Calmo", "Moderado", "Fuerte"]
TEMPERATURE = ["Bajo cero", "Frío", "Templado", "Cálido"]
SNOW = ["Sin nieve", "Con nieve"]

CATEGORY_VALUES = {
    "precipitation_category": PRECIPITATION,
    "wind_category": WIND,
    "temperature_category": TEMPERATURE,
    "snow_category": SNOW,
}


def precipitation_category(col: str, t: Mapping[str, float]) -> Column:
    c = F.col(col)
    return (
        F.when(c.isNull(), None)
        .when(c <= 0, PRECIPITATION[0])
        .when(c < t["precipitation_light_max"], PRECIPITATION[1])
        .when(c < t["precipitation_moderate_max"], PRECIPITATION[2])
        .otherwise(PRECIPITATION[3])
    )


def wind_category(col: str, t: Mapping[str, float]) -> Column:
    c = F.col(col)
    return (
        F.when(c.isNull(), None)
        .when(c < t["wind_calm_max"], WIND[0])
        .when(c < t["wind_moderate_max"], WIND[1])
        .otherwise(WIND[2])
    )


def temperature_category(col: str, t: Mapping[str, float]) -> Column:
    c = F.col(col)
    return (
        F.when(c.isNull(), None)
        .when(c <= t["temperature_freezing_max"], TEMPERATURE[0])
        .when(c <= t["temperature_cold_max"], TEMPERATURE[1])
        .when(c <= t["temperature_mild_max"], TEMPERATURE[2])
        .otherwise(TEMPERATURE[3])
    )


def snow_category(col: str) -> Column:
    c = F.col(col)
    return F.when(c.isNull(), None).when(c > 0, SNOW[1]).otherwise(SNOW[0])


def add_categories(df, thresholds: Mapping[str, float]):
    """Agrega las 4 columnas de categoría a partir de las variables de Silver."""
    return (
        df.withColumn("precipitation_category", precipitation_category("precipitation", thresholds))
        .withColumn("wind_category", wind_category("wind_speed_10m", thresholds))
        .withColumn("temperature_category", temperature_category("temperature_2m", thresholds))
        .withColumn("snow_category", snow_category("snowfall"))
    )
