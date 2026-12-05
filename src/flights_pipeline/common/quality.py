"""Controles de calidad declarativos.

Cada control cuenta filas que fallan. Los de severidad "error" detienen la tarea
(y por lo tanto el Job); los "warn" solo quedan registrados en silver.dq_results.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from flights_pipeline.config import PipelineConfig

DQ_RESULTS_TABLE = "dq_results"

DQ_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType()),
        T.StructField("table_name", T.StringType()),
        T.StructField("check_name", T.StringType()),
        T.StructField("severity", T.StringType()),
        T.StructField("failed_rows", T.LongType()),
        T.StructField("total_rows", T.LongType()),
        T.StructField("passed", T.BooleanType()),
        T.StructField("checked_at", T.TimestampType()),
    ]
)


class DataQualityError(RuntimeError):
    pass


@dataclass(frozen=True)
class Check:
    name: str
    # Expresión SQL que es verdadera para las filas que FALLAN el control.
    failing_rows: str
    severity: str = "error"
    # Fracción de filas que puede fallar sin marcar el control como fallido.
    tolerance: float = 0.0


@dataclass(frozen=True)
class CheckResult:
    table_name: str
    check_name: str
    severity: str
    failed_rows: int
    total_rows: int

    @property
    def passed(self) -> bool:
        return self.failed_rows == 0

    def within(self, tolerance: float) -> bool:
        return self.total_rows == 0 or self.failed_rows / self.total_rows <= tolerance


def evaluate(df: DataFrame, table_name: str, checks: Sequence[Check], unique_key: Sequence[str] = ()) -> list[CheckResult]:
    """Evalúa todos los controles en una sola pasada sobre el DataFrame."""
    aggs = [F.count(F.lit(1)).alias("__total")]
    aggs += [
        F.sum(F.when(F.expr(c.failing_rows), 1).otherwise(0)).alias(f"__c{i}") for i, c in enumerate(checks)
    ]
    row = df.agg(*aggs).collect()[0]
    total = int(row["__total"])
    results = [
        CheckResult(table_name, c.name, c.severity, int(row[f"__c{i}"] or 0), total) for i, c in enumerate(checks)
    ]
    if unique_key:
        dupes = df.groupBy(*unique_key).count().where("count > 1").agg(F.sum(F.col("count") - 1)).collect()[0][0]
        results.append(
            CheckResult(table_name, f"unique({', '.join(unique_key)})", "error", int(dupes or 0), total)
        )
    return results


def run_checks(
    spark: SparkSession,
    cfg: PipelineConfig,
    df: DataFrame,
    table_name: str,
    checks: Sequence[Check],
    unique_key: Sequence[str] = (),
) -> list[CheckResult]:
    """Evalúa, registra en silver.dq_results y falla si algún control 'error' no pasa."""
    results = evaluate(df, table_name, checks, unique_key)
    tolerance = {c.name: c.tolerance for c in checks}
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (cfg.run_id, r.table_name, r.check_name, r.severity, r.failed_rows, r.total_rows,
         r.within(tolerance.get(r.check_name, 0.0)), now)
        for r in results
    ]
    spark.createDataFrame(rows, DQ_SCHEMA).write.mode("append").saveAsTable(cfg.table("silver", DQ_RESULTS_TABLE))

    blocking = [
        r for r in results if r.severity == "error" and not r.within(tolerance.get(r.check_name, 0.0))
    ]
    for r in results:
        print(f"[DQ] {r.table_name} :: {r.check_name} -> {r.failed_rows}/{r.total_rows} fallan ({r.severity})")
    if blocking:
        detail = "; ".join(f"{r.check_name}: {r.failed_rows}" for r in blocking)
        raise DataQualityError(f"Controles bloqueantes fallidos en {table_name}: {detail}")
    return results
