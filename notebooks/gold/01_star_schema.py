# Databricks notebook source
# MAGIC %md
# MAGIC # Gold A · Modelo estrella
# MAGIC Construye dim_date, dim_airline, dim_airport, dim_weather y fact_flights, y valida la integridad referencial.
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
cfg.fail_if_requested("gold_star_schema")

# COMMAND ----------

from flights_pipeline.gold.star_schema import build_star

build_star(spark, cfg)
