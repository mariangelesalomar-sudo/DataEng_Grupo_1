# Databricks notebook source
# MAGIC %md
# MAGIC # Gold B · Dataset de entrenamiento ML
# MAGIC Construye ml_flight_delay_training, su diccionario de datos y el registro de población.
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
cfg.fail_if_requested("gold_ml_training")

# COMMAND ----------

from flights_pipeline.gold.ml_training import build_ml_table

build_ml_table(spark, cfg)
display(spark.table(cfg.table("gold", "ml_population_log")).where(f"run_id = '{cfg.run_id}'"))
