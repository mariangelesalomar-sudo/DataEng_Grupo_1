"""Controles de calidad comunes a todas las tablas silver.

Cada control es una expresión SQL verdadera para las filas que FALLAN. Severidad:
- "error": si falla, la tarea se detiene sin escribir (no se publica un dato malo).
- "warn": se registra en silver.dq_results pero no frena.

La parte pura (Check, CheckResult, blocking_failures, results_from_counts) se testea sin Spark.
count_failures y record_results corren en Databricks o con Databricks Connect.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

DQ_SCHEMA = (
    "_batch_id string, table_name string, check_name string, severity string, "
    "failed_rows long, total_rows long, passed boolean"
)


@dataclass(frozen=True)
class Check:
    name: str
    failing_rows: str  # expresión SQL verdadera para las filas que FALLAN
    severity: str = "error"  # "error" detiene la tarea; "warn" solo se registra


@dataclass(frozen=True)
class CheckResult:
    check_name: str
    severity: str
    failed_rows: int
    total_rows: int

    @property
    def passed(self) -> bool:
        return self.failed_rows == 0


def blocking_failures(results: Sequence[CheckResult]) -> list[CheckResult]:
    """Los controles de severidad 'error' que fallaron: detienen la tarea."""
    return [r for r in results if r.severity == "error" and not r.passed]


def results_from_counts(
    checks: Sequence[Check],
    counts: Mapping[str, int],
    total: int,
    extra: Sequence[CheckResult] = (),
) -> list[CheckResult]:
    """Arma los resultados a partir de los conteos de filas que fallan."""
    return [CheckResult(c.name, c.severity, int(counts.get(c.name) or 0), total) for c in checks] + list(extra)


def raise_if_blocking(results: Sequence[CheckResult], table_name: str, dq_table: str) -> None:
    blocking = blocking_failures(results)
    if blocking:
        raise RuntimeError(
            f"Controles de calidad bloqueantes en {table_name}: "
            + "; ".join(f"{r.check_name}={r.failed_rows}" for r in blocking)
            + f" (ver {dq_table}). No se escribió nada."
        )


# --- Spark -------------------------------------------------------------------

def count_failures(df: Any, checks: Sequence[Check], unique_key: Sequence[str] = ()) -> list[CheckResult]:
    """Evalúa todos los controles en una pasada. Si hay unique_key, agrega el control de clave única."""
    from pyspark.sql import functions as F

    aggs = [F.count(F.lit(1)).alias("__total")] + [
        F.sum(F.when(F.expr(c.failing_rows), 1).otherwise(0)).alias(c.name) for c in checks
    ]
    row = df.agg(*aggs).collect()[0]
    total = int(row["__total"])
    extra: list[CheckResult] = []
    if unique_key:
        dupes = (
            df.groupBy(*unique_key).count().where("count > 1")
            .agg(F.sum(F.col("count") - 1).alias("d")).collect()[0]["d"]
        )
        extra.append(CheckResult(f"clave_unica({', '.join(unique_key)})", "error", int(dupes or 0), total))
    return results_from_counts(checks, row.asDict(), total, extra)


def record_results(spark: Any, results: Sequence[CheckResult], table_name: str, dq_table: str, batch_id: str) -> None:
    """Agrega los resultados a silver.dq_results y los imprime."""
    from pyspark.sql import functions as F

    (
        spark.createDataFrame(
            [(batch_id, table_name, r.check_name, r.severity, r.failed_rows, r.total_rows, r.passed)
             for r in results],
            DQ_SCHEMA,
        )
        .withColumn("checked_at", F.current_timestamp())
        .write.format("delta").mode("append").saveAsTable(dq_table)
    )
    for r in results:
        print(f"  [calidad] {r.check_name}: {r.failed_rows:,}/{r.total_rows:,} fallan ({r.severity})")
