# Databricks notebook source
# MAGIC %md
# MAGIC # Gold A · Preguntas de negocio
# MAGIC Ejecuta las tres consultas de `sql/analytics` usando solo la tabla de hechos y las dimensiones.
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
cfg.fail_if_requested("gold_analytics")

# COMMAND ----------

from flights_pipeline.gold.analytics import run_queries

results = run_queries(spark, cfg)

# COMMAND ----------

display(results["q1_tasa_demora_por_aerolinea_mes"])

# COMMAND ----------

display(results["q2_retraso_salida_por_clima_top10"])

# COMMAND ----------

display(results["q3_top10_rutas_retraso_llegada"])
