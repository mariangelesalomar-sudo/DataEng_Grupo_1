"""Tarea: ejecuta las 3 consultas de la consigna sobre gold A e imprime y guarda el resultado.

Corre después de gold_star. Los resultados quedan en gold (q1_..., q2_..., q3_...) como
evidencia para el informe. Con --no-save solo los imprime.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/gold_queries.py --no-save
    python jobs/gold_queries.py --catalog vuelos_grupo_1
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from tpi_vuelos.config import load_config
from tpi_vuelos.gold.queries import run_queries
from tpi_vuelos.spark import get_spark
from tpi_vuelos.tasks.gold_star import star_tables


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--no-save", action="store_true", help="Solo imprime; no guarda los resultados")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    cfg = load_config(overrides={"environment.catalog": args.catalog} if args.catalog else None)
    env = cfg["environment"]
    t = star_tables(cfg)
    names = {"fact_flights": t.fact, "dim_date": t.dim_date, "dim_airline": t.dim_airline,
             "dim_airport": t.dim_airport, "dim_weather": t.dim_weather}
    print(f"Gold A, consultas | catálogo={env['catalog']}")
    run_queries(get_spark(), names, f"{env['catalog']}.{env['gold_schema']}", save=not args.no_save)


if __name__ == "__main__":
    main()
