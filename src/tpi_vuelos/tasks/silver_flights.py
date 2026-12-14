"""Tarea: bronze.flights -> silver.flights (+ flights_quarantine y airport_code_map).

Reemplaza en silver el rango de fechas de la corrida (re-ejecutable sin duplicar). Si algún
control de calidad bloqueante falla, no escribe nada. Con --dry-run muestra la traducción de
octubre, la cuarentena y los controles sin escribir.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/silver_flights.py --dry-run
    python jobs/silver_flights.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
    python jobs/silver_flights.py --start-date 2015-10-01 --end-date 2015-10-31
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date

from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.flights.silver import build_silver_flights
from tpi_vuelos.spark import get_spark


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--start-date", default="", help="yyyy-mm-dd (vacío = run.start_date)")
    p.add_argument("--end-date", default="", help="yyyy-mm-dd (vacío = run.end_date)")
    p.add_argument("--batch-id", default="", help="Id de la corrida (vacío = id nuevo)")
    p.add_argument("--dry-run", action="store_true", help="Muestra conteos y controles sin escribir")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    overrides = {
        key: value
        for key, value in {
            "environment.catalog": args.catalog,
            "run.start_date": args.start_date,
            "run.end_date": args.end_date,
        }.items()
        if value
    }
    cfg = load_config(overrides=overrides)
    env, f = cfg["environment"], cfg["flights"]
    catalog = env["catalog"]
    start = date.fromisoformat(cfg["run"]["start_date"])
    end = date.fromisoformat(cfg["run"]["end_date"])
    if start > end:
        raise ValueError(f"start_date {start} es posterior a end_date {end}")
    bronze = f"{catalog}.{env['bronze_schema']}"
    silver = f"{catalog}.{env['silver_schema']}"
    target = f"{silver}.{f['silver_table']}"
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"

    mode = " | DRY-RUN" if args.dry_run else ""
    print(f"Silver F1 | catálogo={catalog} | {start} a {end} | lote={batch_id}{mode}")
    build_silver_flights(
        get_spark(),
        bronze_table=f"{bronze}.{f['bronze_table']}",
        airlines_table=f"{bronze}.{f['bronze_airlines_table']}",
        airports_table=f"{bronze}.{f['bronze_airports_table']}",
        target_table=target,
        quarantine_table=f"{silver}.{f['quarantine_table']}",
        code_map_table=f"{silver}.{f['code_map_table']}",
        dq_table=f"{silver}.{f['dq_table']}",
        start=start,
        end=end,
        batch_id=batch_id,
        delay_threshold=int(f["delay_threshold_minutes"]),
        reference_months=[int(m) for m in f["code_map_reference_months"]],
        min_agreement=float(f["code_map_min_agreement"]),
        min_flights=int(f["code_map_min_flights"]),
        dry_run=args.dry_run,
    )
    if not args.dry_run:
        print(f"  Listo: {target}")


if __name__ == "__main__":
    main()
