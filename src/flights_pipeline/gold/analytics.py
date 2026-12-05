"""Ejecuta las consultas de sql/analytics contra el modelo estrella."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from flights_pipeline.config import REPO_ROOT, PipelineConfig

QUERIES_DIR = REPO_ROOT / "sql" / "analytics"


def load_queries(directory: Path = QUERIES_DIR) -> dict[str, str]:
    return {p.stem: p.read_text(encoding="utf-8").strip().rstrip(";") for p in sorted(directory.glob("*.sql"))}


def run_queries(spark: SparkSession, cfg: PipelineConfig) -> dict[str, DataFrame]:
    spark.sql(f"USE CATALOG {cfg.catalog}")
    results = {}
    for name, sql in load_queries().items():
        df = spark.sql(sql)
        if df.isEmpty():
            raise RuntimeError(f"La consulta {name} no devolvió filas")
        results[name] = df
    return results
