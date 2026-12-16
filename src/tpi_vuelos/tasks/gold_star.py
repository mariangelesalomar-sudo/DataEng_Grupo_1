"""Tarea: silver -> gold A (fact_flights, dim_date, dim_airline, dim_airport, dim_weather).

Reemplaza las dimensiones completas y la tabla de hechos en el rango de fechas de la corrida
(re-ejecutable sin duplicar). Si algún control bloqueante falla (integridad referencial, clave
única, filas distintas de silver, años sin feriados nacionales), no escribe nada. Con --dry-run muestra los controles sin escribir.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/gold_star.py --dry-run
    python jobs/gold_star.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
    python jobs/gold_star.py --start-date 2015-10-01 --end-date 2015-10-31
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date

from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.gold.star import StarTables, WeatherThresholds, build_star
from tpi_vuelos.spark import get_spark


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--start-date", default="", help="yyyy-mm-dd (vacío = run.start_date)")
    p.add_argument("--end-date", default="", help="yyyy-mm-dd (vacío = run.end_date)")
    p.add_argument("--batch-id", default="", help="Id de la corrida (vacío = id nuevo)")
    p.add_argument("--dry-run", action="store_true", help="Muestra conteos y controles sin escribir")
    return p.parse_args(argv)


def star_tables(cfg: dict) -> StarTables:
    env, g = cfg["environment"], cfg["gold"]
    gold = f"{env['catalog']}.{env['gold_schema']}"
    return StarTables(
        fact=f"{gold}.{g['fact_table']}",
        dim_date=f"{gold}.{g['dim_date_table']}",
        dim_airline=f"{gold}.{g['dim_airline_table']}",
        dim_airport=f"{gold}.{g['dim_airport_table']}",
        dim_weather=f"{gold}.{g['dim_weather_table']}",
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
    target = star_tables(cfg)
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"

    mode = " | DRY-RUN" if args.dry_run else ""
    print(f"Gold A | catálogo={catalog} | {start} a {end} | lote={batch_id}{mode}")
    build_star(
        get_spark(),
        flights=f"{silver}.{f['silver_table']}",
        airlines=f"{silver}.{f['silver_airlines_table']}",
        airports=f"{silver}.{f['silver_airports_table']}",
        weather_hourly=f"{silver}.{w['hourly_table']}",
        weather_airports=f"{silver}.{w['airports_table']}",
        holidays=f"{silver}.{h['holidays_table']}",
        holiday_country=h["country_code"],
        target=target,
        dq_table=f"{catalog}.{g['dq_schema']}.{g['dq_table']}",
        start=start,
        end=end,
        batch_id=batch_id,
        top_n=int(g["weather_top_n"]),
        delay_threshold=int(f["delay_threshold_minutes"]),
        thresholds=WeatherThresholds.from_config(g),
        reader_principal=g["reader_principal"],
        catalog=catalog,
        gold_schema=env["gold_schema"],
        dry_run=args.dry_run,
    )
    if not args.dry_run:
        print(f"  Listo: {', '.join(target.all())}")


if __name__ == "__main__":
    main()
