"""Tarea: bronze.weather_raw -> silver.weather_hourly (una fila por aeropuerto y hora del reloj).

Reemplaza en silver el rango de fechas de la corrida (re-ejecutable sin duplicar). Antes de
procesar verifica la conversión de horas de Spark contra la referencia en Python, y si algún
control de calidad bloqueante falla, no escribe nada.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/silver_weather.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
    python jobs/silver_weather.py --start-date 2015-03-01 --end-date 2015-03-31
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date

from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.spark import get_spark
from tpi_vuelos.weather.silver import build_weather_hourly


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--start-date", default="", help="yyyy-mm-dd (vacío = run.start_date)")
    p.add_argument("--end-date", default="", help="yyyy-mm-dd (vacío = run.end_date)")
    p.add_argument("--batch-id", default="", help="Id de la corrida (vacío = id nuevo)")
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
    env, w = cfg["environment"], cfg["weather"]
    catalog = env["catalog"]
    start = date.fromisoformat(cfg["run"]["start_date"])
    end = date.fromisoformat(cfg["run"]["end_date"])
    if start > end:
        raise ValueError(f"start_date {start} es posterior a end_date {end}")
    target = f"{catalog}.{env['silver_schema']}.{w['hourly_table']}"
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"

    print(f"Silver F2 | catálogo={catalog} | {start} a {end} | lote={batch_id}")
    build_weather_hourly(
        get_spark(),
        bronze_table=f"{catalog}.{env['bronze_schema']}.{w['raw_table']}",
        target_table=target,
        dq_table=f"{catalog}.{env['silver_schema']}.{w['dq_table']}",
        variables=w["hourly_variables"],
        start=start,
        end=end,
        batch_id=batch_id,
    )
    print(f"  Listo: {target}")


if __name__ == "__main__":
    main()
