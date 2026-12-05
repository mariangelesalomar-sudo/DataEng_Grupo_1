# Databricks notebook source
# MAGIC %md
# MAGIC # Silver · Clima horario
# MAGIC Expande el JSON de Open-Meteo a una fila por aeropuerto y hora local.
# MAGIC
# MAGIC Punto de entrada del Job: la lógica vive en `src/flights_pipeline`. Los parámetros llegan como widgets.

# COMMAND ----------

import sys
from pathlib import Path

repo_root = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "src" / "flights_pipeline").is_dir())
sys.path.insert(0, str(repo_root / "src"))

from flights_pipeline.config import PipelineConfig

cfg = PipelineConfig.from_widgets(dbutils)
print(cfg)
cfg.fail_if_requested("silver_weather")

# COMMAND ----------

from flights_pipeline.silver.weather import build_weather

build_weather(spark, cfg)
