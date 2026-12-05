# Databricks notebook source
# MAGIC %md
# MAGIC # Silver · Feriados
# MAGIC Una fila por fecha de feriado, con indicador de feriado federal.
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
cfg.fail_if_requested("silver_holidays")

# COMMAND ----------

from flights_pipeline.silver.holidays import build_holidays

build_holidays(spark, cfg)
