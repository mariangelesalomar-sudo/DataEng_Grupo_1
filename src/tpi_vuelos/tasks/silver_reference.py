"""Tarea: bronze.airlines / bronze.airports -> silver.airlines / silver.airports.

Reemplaza las dos tablas completas (son chicas). Si algún control bloqueante falla en cualquiera
de las dos, no escribe ninguna. Con --dry-run muestra los controles sin escribir.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/silver_reference.py --dry-run
    python jobs/silver_reference.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.flights.reference import build_silver_reference
from tpi_vuelos.spark import get_spark
from tpi_vuelos.weather.airports import parse_overrides


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--batch-id", default="", help="Id de la corrida (vacío = id nuevo)")
    p.add_argument("--dry-run", action="store_true", help="Muestra los controles sin escribir")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    cfg = load_config(overrides={"environment.catalog": args.catalog} if args.catalog else None)
    env, f = cfg["environment"], cfg["flights"]
    catalog = env["catalog"]
    bronze = f"{catalog}.{env['bronze_schema']}"
    silver = f"{catalog}.{env['silver_schema']}"
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"

    mode = " | DRY-RUN" if args.dry_run else ""
    print(f"Silver F1 referencia | catálogo={catalog} | lote={batch_id}{mode}")
    build_silver_reference(
        get_spark(),
        bronze_airlines_table=f"{bronze}.{f['bronze_airlines_table']}",
        bronze_airports_table=f"{bronze}.{f['bronze_airports_table']}",
        airlines_table=f"{silver}.{f['silver_airlines_table']}",
        airports_table=f"{silver}.{f['silver_airports_table']}",
        dq_table=f"{silver}.{f['dq_table']}",
        batch_id=batch_id,
        overrides=parse_overrides(cfg.get("airport_coordinate_overrides")),
        dry_run=args.dry_run,
    )
    if not args.dry_run:
        print(f"  Listo: {silver}.{f['silver_airlines_table']}, {silver}.{f['silver_airports_table']}")


if __name__ == "__main__":
    main()
