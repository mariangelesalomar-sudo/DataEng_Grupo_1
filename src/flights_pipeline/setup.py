"""Crea (si no existen) catálogo, esquemas por capa, volumen de landing y permisos."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession

from flights_pipeline.config import PipelineConfig

SCHEMAS = {
    "bronze": "Datos tal como llegan de las fuentes (F1 Kaggle, F2 Open-Meteo, F3 Nager.Date) + trazabilidad",
    "silver": "Datos validados y conformados; visión única de la que se alimentan los productos Gold",
    "gold": "Productos de datos: modelo estrella de puntualidad y dataset de entrenamiento ML",
}


def _quote(identifier: str) -> str:
    return "`" + identifier.replace("`", "``") + "`"


def setup_catalog(
    spark: SparkSession,
    cfg: PipelineConfig,
    managed_location: str = "",
    gold_reader: str = "",
) -> None:
    location = f" MANAGED LOCATION '{managed_location}'" if managed_location else ""
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {cfg.catalog}{location} COMMENT 'TPI Vuelos 2015 - Grupo 1'")
    for schema, comment in SCHEMAS.items():
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{schema} COMMENT '{comment}'")
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS {cfg.catalog}.bronze.landing "
        "COMMENT 'Archivos crudos: CSV de Kaggle (carga manual) y respuestas JSON de las APIs'"
    )
    landing = cfg.section("landing")
    for sub in ("flights", "airlines", "airports"):
        os.makedirs(cfg.landing_path("kaggle_dir", sub), exist_ok=True)
    for key in ("weather_dir", "holidays_dir", "checkpoints_dir"):
        os.makedirs(f"{cfg.landing_root}/{landing[key]}", exist_ok=True)

    if gold_reader:
        principal = _quote(gold_reader)
        spark.sql(f"GRANT USE CATALOG ON CATALOG {cfg.catalog} TO {principal}")
        spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {cfg.catalog}.gold TO {principal}")
