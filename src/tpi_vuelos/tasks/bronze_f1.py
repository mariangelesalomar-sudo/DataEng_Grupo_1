"""Tarea: F1 (CSV de Kaggle) -> tablas bronze.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/bronze_f1.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from tpi_vuelos.bronze.kaggle import ingest_csv, resolve_volume_path
from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.spark import get_spark


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--catalog", default="", help="Catálogo destino (vacío = el de config/base.toml)")
    p.add_argument("--batch-id", default="", help="Lote de carga (vacío = id nuevo)")
    p.add_argument("--files", default="", help="Archivos a cargar, separados por coma (vacío = todos)")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    overrides = {"environment.catalog": args.catalog} if args.catalog else {}
    cfg = load_config(overrides=overrides)

    catalog = cfg["environment"]["catalog"]
    schema = cfg["environment"]["bronze_schema"]
    src = cfg["source"]["flights"]
    volume = resolve_volume_path(src["volume_path"], catalog)
    files = [f.strip() for f in args.files.split(",") if f.strip()] or src["files"]
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"

    spark = get_spark()
    print(f"Bronze F1 | catálogo={catalog} | lote={batch_id} | volumen={volume}")
    for file_name in files:
        r = ingest_csv(
            spark, catalog=catalog, schema=schema, volume_path=volume,
            file_name=file_name, batch_id=batch_id,
        )
        print(f"  {r.source_file} -> {r.table}: {r.rows_loaded:,} filas, {r.rows_rejected:,} rechazadas")


if __name__ == "__main__":
    main()
