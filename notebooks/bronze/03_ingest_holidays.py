# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · Feriados Nager.Date (F3, opcional)
# MAGIC Descarga los feriados públicos de EE.UU. de los años del rango.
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
cfg.fail_if_requested("bronze_holidays")

# COMMAND ----------

from flights_pipeline.bronze.holidays import ingest_holidays

print(f"Años cargados: {ingest_holidays(spark, cfg)}")
