"""Tarea: elegir los N aeropuertos de origen con más vuelos -> silver.weather_airports.

Lee bronze.flights y bronze.airports. Con --dry-run muestra la lista sin guardar nada.

Uso:
    python jobs/weather_airports.py --dry-run
    python jobs/weather_airports.py --catalog vuelos_grupo_1 --top-n 50
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from tpi_vuelos.config import load_config
from tpi_vuelos.spark import get_spark
from tpi_vuelos.weather.airports import build_weather_airports


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--top-n", default="", help="Cantidad de aeropuertos (vacío = weather.top_n_origin_airports)")
    p.add_argument("--dry-run", action="store_true", help="Solo mostrar la lista, sin guardar")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    overrides = {}
    if args.catalog:
        overrides["environment.catalog"] = args.catalog
    if args.top_n:
        overrides["weather.top_n_origin_airports"] = int(args.top_n)
    cfg = load_config(overrides=overrides)
    env, w = cfg["environment"], cfg["weather"]

    ranked, excluded = build_weather_airports(
        get_spark(),
        catalog=env["catalog"],
        bronze_schema=env["bronze_schema"],
        silver_schema=env["silver_schema"],
        n=w["top_n_origin_airports"],
        table=w["airports_table"],
        write=not args.dry_run,
    )
    total = sum(a.flights for a in ranked)
    print(f"{len(ranked)} aeropuertos elegidos ({total:,} vuelos). "
          f"Fuera del ranking por código no IATA: {excluded.codes} códigos, {excluded.flights:,} vuelos.")
    for a in ranked:
        print(f"  {a.rank:>3}  {a.iata_code}  {a.flights:>9,}  {a.name}")
    if args.dry_run:
        print("--dry-run: no se guardó nada.")


if __name__ == "__main__":
    main()
