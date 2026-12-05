# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze · CSV de Kaggle (F1)
# MAGIC Carga incremental con Auto Loader de un archivo de Kaggle (widget `entity`: flights, airlines o airports).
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
cfg.fail_if_requested("bronze_kaggle")

# COMMAND ----------

from flights_pipeline.bronze.kaggle_files import ingest_entity

dbutils.widgets.text("entity", "flights")
entity = dbutils.widgets.get("entity")
cfg.fail_if_requested(f"bronze_{entity}")
ingest_entity(spark, cfg, entity)
display(spark.table(cfg.table("bronze", "load_log")).where(f"entity = '{entity}'").orderBy("logged_at", ascending=False).limit(5))
