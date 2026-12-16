"""Tarea: F3 (Nager.Date) -> bronze.holidays_raw.

Pide los feriados de los años del rango de la corrida (más los años extra de config) que todavía
no estén en bronze, y guarda cada respuesta tal cual. Con --dry-run solo muestra qué años pediría:
no llama a la API ni escribe nada.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/bronze_holidays.py --dry-run
    python jobs/bronze_holidays.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
"""

from __future__ import annotations

import argparse
import urllib.error
from collections.abc import Sequence
from datetime import date, datetime, timezone

from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.holidays import bronze as hb
from tpi_vuelos.holidays.nager import build_url, plan_years, validate_payload, years_for_range
from tpi_vuelos.spark import get_spark
from tpi_vuelos.weather.open_meteo import fetch_json

# Lo que puede fallar en una llamada y no debe cortar las demás
CALL_ERRORS = (urllib.error.URLError, TimeoutError, ConnectionError, ValueError)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--start-date", default="", help="yyyy-mm-dd (vacío = run.start_date)")
    p.add_argument("--end-date", default="", help="yyyy-mm-dd (vacío = run.end_date)")
    p.add_argument("--batch-id", default="", help="Lote de carga (vacío = id nuevo)")
    p.add_argument("--force-reload", default="false", help="true = volver a pedir los años ya cargados")
    p.add_argument("--dry-run", action="store_true", help="Solo mostrar qué años se pedirían")
    return p.parse_args(argv)


def is_true(value: str) -> bool:
    return value.strip().lower() in ("true", "1", "yes", "si", "sí")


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
    country = h["country_code"].upper()
    raw_table = f"{catalog}.{env['bronze_schema']}.{h['raw_table']}"
    errors_table = f"{catalog}.{env['bronze_schema']}.{h['errors_table']}"
    start = date.fromisoformat(cfg["run"]["start_date"])
    end = date.fromisoformat(cfg["run"]["end_date"])
    years = years_for_range(start, end, h["extra_years_before"], h["extra_years_after"])
    force = is_true(args.force_reload)
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"

    spark = get_spark()
    loaded = hb.loaded_years(spark, raw_table, country)
    plan = plan_years(years, loaded, force)

    print(f"Bronze F3 | catálogo={catalog} | país={country} | años {years[0]}–{years[-1]} | "
          f"lote={batch_id} | force_reload={force}")
    print(f"  Ya cargados: {sorted(loaded) or 'ninguno'}; a pedir: {plan or 'ninguno'} ({len(plan)} llamadas)")
    if not plan:
        print("  Nada para pedir: todos los años ya están cargados.")
        return
    if args.dry_run:
        for y in plan:
            print(f"  GET {build_url(h['base_url'], y, country)}")
        print("  --dry-run: no se llama a la API ni se escribe nada.")
        return

    rows: list[tuple] = []
    error_rows: list[tuple] = []
    for y in plan:
        url = build_url(h["base_url"], y, country)
        try:
            payload = validate_payload(
                fetch_json(
                    url,
                    max_retries=h["max_retries"],
                    backoff_seconds=h["backoff_seconds"],
                    timeout=h["timeout_seconds"],
                ),
                y, country,
            )
            rows.append(hb.raw_record(country, y, payload, url=url, batch_id=batch_id,
                                      ingested_at=datetime.now(timezone.utc)))
            print(f"  {country} {y}: {len(payload)} feriados")
        except CALL_ERRORS as err:
            print(f"  ERROR {country} {y}: {err}")
            error_rows.append(hb.error_record(country, y, err, url=url, target_table=raw_table,
                                              batch_id=batch_id, ingested_at=datetime.now(timezone.utc)))

    hb.merge_raw(spark, rows, raw_table)
    hb.append_errors(spark, error_rows, errors_table)
    if error_rows:
        raise RuntimeError(
            f"{len(error_rows)} año(s) quedaron sin datos (ver {errors_table}). "
            "Re-ejecutar o reparar la corrida: solo se piden los que faltan."
        )
    print(f"  Listo: {len(rows)} año(s) guardados en {raw_table}")


if __name__ == "__main__":
    main()
