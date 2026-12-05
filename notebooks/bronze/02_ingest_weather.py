# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Clima horario Open-Meteo (F2)
# MAGIC Descarga el clima de los N aeropuertos de origen con más vuelos, mes a mes, controlando la cuota de la API.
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
cfg.fail_if_requested("bronze_weather")

# COMMAND ----------

from flights_pipeline.bronze.weather import ingest_weather

summary = ingest_weather(spark, cfg)
print(summary)
