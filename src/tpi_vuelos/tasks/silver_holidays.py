"""Tarea: bronze.holidays_raw -> silver.holidays (un feriado por fila).

Reemplaza en silver los años de la corrida (re-ejecutable sin duplicar). Si algún control de
calidad bloqueante falla, no escribe nada. Con --dry-run muestra los conteos y los controles sin
escribir.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/silver_holidays.py --dry-run
    python jobs/silver_holidays.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date

from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.holidays.nager import years_for_range
from tpi_vuelos.holidays.silver import build_holidays
from tpi_vuelos.spark import get_spark


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--start-date", default="", help="yyyy-mm-dd (vacío = run.start_date)")
    p.add_argument("--end-date", default="", help="yyyy-mm-dd (vacío = run.end_date)")
    p.add_argument("--batch-id", default="", help="Id de la corrida (vacío = id nuevo)")
    p.add_argument("--dry-run", action="store_true", help="Mostrar conteos y controles sin escribir")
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
    env, h = cfg["environment"], cfg["holidays"]
    catalog = env["catalog"]
    start = date.fromisoformat(cfg["run"]["start_date"])
    end = date.fromisoformat(cfg["run"]["end_date"])
    years = years_for_range(start, end, h["extra_years_before"], h["extra_years_after"])
    target = f"{catalog}.{env['silver_schema']}.{h['holidays_table']}"
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"

    print(f"Silver F3 | catálogo={catalog} | país={h['country_code']} | años {years[0]}–{years[-1]} | lote={batch_id}")
    build_holidays(
        get_spark(),
        bronze_table=f"{catalog}.{env['bronze_schema']}.{h['raw_table']}",
        target_table=target,
        dq_table=f"{catalog}.{env['silver_schema']}.{h['dq_table']}",
        country_code=h["country_code"],
        years=years,
        expected_national_min=h["expected_national_min"],
        expected_national_max=h["expected_national_max"],
        batch_id=batch_id,
        dry_run=args.dry_run,
    )
    if not args.dry_run:
        print(f"  Listo: {target}")


if __name__ == "__main__":
    main()
