"""Sesión de Spark: la del cluster en Databricks, o Databricks Connect desde la máquina local."""

from __future__ import annotations

from typing import Any


def get_spark() -> Any:
    try:
        from databricks.connect import DatabricksSession
    except ImportError:
        from pyspark.sql import SparkSession

        return SparkSession.builder.getOrCreate()
    return DatabricksSession.builder.getOrCreate()
