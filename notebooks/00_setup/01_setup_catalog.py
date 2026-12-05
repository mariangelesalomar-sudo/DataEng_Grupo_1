# Databricks notebook source
# MAGIC %md
# MAGIC # Setup · Catálogo, esquemas y volumen
# MAGIC Crea, si no existen, el catálogo del entorno, los esquemas bronze/silver/gold, el volumen de landing y el permiso de lectura sobre gold.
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
cfg.fail_if_requested("setup")

# COMMAND ----------

from flights_pipeline.setup import setup_catalog

dbutils.widgets.text("catalog_managed_location", "")
dbutils.widgets.text("gold_reader", "")
setup_catalog(
    spark,
    cfg,
    managed_location=dbutils.widgets.get("catalog_managed_location"),
    gold_reader=dbutils.widgets.get("gold_reader"),
)
display(spark.sql(f"SHOW SCHEMAS IN {cfg.catalog}"))
