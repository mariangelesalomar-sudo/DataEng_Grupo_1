"""Tarea: F1 (CSV de Kaggle en el volumen) -> bronze.airlines, bronze.airports y bronze.flights.

Copia cada CSV tal cual (todo texto) con las columnas de linaje y reemplaza la tabla completa.
Lo que no se puede ingestar va a bronze.ingestion_errors; si algún archivo no se cargó, la tarea
termina en error. Con --dry-run solo revisa que los archivos existan y tengan el encabezado
esperado (lee la primera línea): no escribe nada.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/bronze_flights.py --dry-run
    python jobs/bronze_flights.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import datetime, timezone

from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.flights import bronze as fb
from tpi_vuelos.spark import get_spark


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--batch-id", default="", help="Lote de carga (vacío = id nuevo)")
    p.add_argument("--max-bad-rows", default="", help="Filas mal formadas toleradas por archivo (vacío = config)")
    p.add_argument("--dry-run", action="store_true", help="Solo revisar archivos y encabezados")
    return p.parse_args(argv)


def build_config(args: argparse.Namespace) -> dict:
    overrides = {
        key: value
        for key, value in {
            "environment.catalog": args.catalog,
            "flights.max_bad_rows": int(args.max_bad_rows) if args.max_bad_rows else "",
        }.items()
        if value != ""
    }
    return load_config(overrides=overrides)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    cfg = build_config(args)
    env, f = cfg["environment"], cfg["flights"]
    errors_table = f"{env['catalog']}.{env['bronze_schema']}.{f['errors_table']}"
    max_bad_rows = int(f["max_bad_rows"])
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"
    files = fb.source_files(cfg)

    print(
        f"Bronze F1 | catálogo={env['catalog']} | lote={batch_id} | "
        f"max_bad_rows={max_bad_rows} | dry_run={args.dry_run}"
    )
    spark = get_spark()
    results = [
        fb.load_file(
            spark, file, batch_id=batch_id, errors_table=errors_table, max_bad_rows=max_bad_rows,
            ingested_at=datetime.now(timezone.utc), dry_run=args.dry_run,
        )
        for file in files
    ]
    for line in fb.describe_results(results):
        print(line)

    failed = [r for r in results if not r.loaded]
    if args.dry_run:
        print("  --dry-run: no se escribió nada." + (" Hay archivos con problemas." if failed else ""))
        if failed:
            raise SystemExit(1)
        return
    if failed:
        raise RuntimeError(
            f"{len(failed)} archivo(s) no se cargaron (ver {errors_table}). Corregir y re-ejecutar o "
            "reparar la corrida: cada tabla se reemplaza completa, sin duplicar."
        )
    print("  Listo.")


if __name__ == "__main__":
    main()
