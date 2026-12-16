"""Tarea: silver -> gold B (ml_flight_delay_training, su diccionario y su registro de exclusiones).

Reemplaza la tabla de entrenamiento en el rango de fechas de la corrida (re-ejecutable sin
duplicar); el diccionario se reemplaza completo y el registro de exclusiones agrega una entrada por
corrida. No depende de Gold A: lee solo silver, así que en el Job corre en paralelo con gold_star.
Si algún control bloqueante falla, no escribe nada. Con --dry-run muestra el embudo, las
particiones y los controles sin escribir.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/gold_ml_training.py --dry-run
    python jobs/gold_ml_training.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
    python jobs/gold_ml_training.py --start-date 2015-10-01 --end-date 2015-10-31
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date

from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.gold.ml_training import MlParams, MlTables, build_ml_training
from tpi_vuelos.gold.star import WeatherThresholds
from tpi_vuelos.spark import get_spark


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--start-date", default="", help="yyyy-mm-dd (vacío = run.start_date)")
    p.add_argument("--end-date", default="", help="yyyy-mm-dd (vacío = run.end_date)")
    p.add_argument("--batch-id", default="", help="Id de la corrida (vacío = id nuevo)")
    p.add_argument("--dry-run", action="store_true", help="Muestra embudo, particiones y controles sin escribir")
    return p.parse_args(argv)


def ml_tables(cfg: dict) -> MlTables:
    env, m = cfg["environment"], cfg["gold_ml"]
    gold = f"{env['catalog']}.{env['gold_schema']}"
    return MlTables(
        training=f"{gold}.{m['table']}",
        dictionary=f"{gold}.{m['dictionary_table']}",
        exclusions=f"{gold}.{m['exclusions_table']}",
    )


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
    env, f, w, g, h = cfg["environment"], cfg["flights"], cfg["weather"], cfg["gold"], cfg["holidays"]
    catalog = env["catalog"]
    start = date.fromisoformat(cfg["run"]["start_date"])
    end = date.fromisoformat(cfg["run"]["end_date"])
    if start > end:
        raise ValueError(f"start_date {start} es posterior a end_date {end}")
    silver = f"{catalog}.{env['silver_schema']}"
    target = ml_tables(cfg)
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"

    mode = " | DRY-RUN" if args.dry_run else ""
    print(f"Gold B | catálogo={catalog} | {start} a {end} | lote={batch_id}{mode}")
    build_ml_training(
        get_spark(),
        flights=f"{silver}.{f['silver_table']}",
        quarantine=f"{silver}.{f['quarantine_table']}",
        weather_hourly=f"{silver}.{w['hourly_table']}",
        weather_airports=f"{silver}.{w['airports_table']}",
        holidays=f"{silver}.{h['holidays_table']}",
        holiday_country=h["country_code"],
        target=target,
        dq_table=f"{catalog}.{g['dq_schema']}.{g['dq_table']}",
        start=start,
        end=end,
        batch_id=batch_id,
        params=MlParams.from_config(cfg),
        thresholds=WeatherThresholds.from_config(g),
        dry_run=args.dry_run,
    )
    if not args.dry_run:
        print(f"  Listo: {', '.join(target.all())}")


if __name__ == "__main__":
    main()
