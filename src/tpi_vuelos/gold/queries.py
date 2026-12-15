"""Las 3 consultas SQL de la consigna sobre el modelo estrella de Gold A.

Cada consulta vive en un archivo .sql (gold/sql/) con marcadores {fact_flights}, {dim_date},
{dim_airline}, {dim_airport} y {dim_weather}, que se reemplazan por las tablas de gold. Usan solo
la tabla de hechos y sus dimensiones, como pide la consigna. La tarea las ejecuta, imprime el
resultado y lo guarda en gold (q1_..., q2_..., q3_...) como evidencia para el informe.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .. import tables

SQL_DIR = Path(__file__).resolve().parent / "sql"
PLACEHOLDERS = ("fact_flights", "dim_date", "dim_airline", "dim_airport", "dim_weather")
_PLACEHOLDER = re.compile(r"\{([a-z_]+)\}")


@dataclass(frozen=True)
class Query:
    name: str  # nombre del archivo sin .sql y de la tabla de resultados
    question: str  # la pregunta de la consigna


QUERIES = (
    Query("q1_arrival_delay_rate_by_airline_month",
          "Tasa de vuelos con llegada demorada 15 minutos o más, por aerolínea y mes"),
    Query("q2_departure_delay_by_weather_top10",
          "Retraso promedio de salida según precipitación y viento, en los 10 aeropuertos de origen con más vuelos"),
    Query("q3_top10_routes_arrival_delay",
          "Las 10 rutas con mayor retraso promedio de llegada, entre las rutas con al menos 1.000 vuelos"),
)


def render(query: Query, table_names: Mapping[str, str]) -> str:
    """El SQL de la consulta con los marcadores reemplazados. Falla si falta alguno."""
    text = (SQL_DIR / f"{query.name}.sql").read_text(encoding="utf-8")
    missing = sorted(set(_PLACEHOLDER.findall(text)) - set(table_names))
    if missing:
        raise KeyError(f"{query.name}: faltan tablas para {missing}")
    return _PLACEHOLDER.sub(lambda m: table_names[m.group(1)], text)


def run_queries(spark: Any, table_names: Mapping[str, str], results_schema: str = "", save: bool = True) -> dict[str, Any]:
    """Ejecuta las 3 consultas, imprime el resultado y, si save, lo guarda en results_schema."""
    out = {}
    for q in QUERIES:
        df = spark.sql(render(q, table_names))
        rows = df.collect()
        print(f"\n== {q.name}: {q.question} ({len(rows)} filas)")
        print(" | ".join(df.columns))
        for r in rows[:40]:
            print(" | ".join("" if v is None else str(v) for v in r))
        if len(rows) > 40:
            print(f"... ({len(rows) - 40} filas más en la tabla de resultados)")
        if save:
            table = f"{results_schema}.{q.name}"
            tables.overwrite(spark, df, table, f"Gold A, resultado de la consulta de la consigna: {q.question}.", {})
            print(f"  Guardado en {table}")
        out[q.name] = rows
    return out
