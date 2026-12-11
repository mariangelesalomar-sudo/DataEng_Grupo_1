"""Tarea: F2 (Open-Meteo) -> bronze.weather_raw.

Lee los aeropuertos elegidos de silver.weather_airports, pide el clima de los (aeropuerto, mes)
que falten y los guarda tal cual. Con --dry-run solo muestra el plan y el costo: no llama a la
API ni escribe nada.

Uso (local con Databricks Connect, o desde el Job):
    python jobs/bronze_weather.py --dry-run
    python jobs/bronze_weather.py --catalog vuelos_grupo_1 --batch-id {{job.run_id}}
"""

from __future__ import annotations

import argparse
import urllib.error
from collections.abc import Sequence
from datetime import date, datetime, timezone

from tpi_vuelos.bronze.lineage import new_batch_id
from tpi_vuelos.config import load_config
from tpi_vuelos.spark import get_spark
from tpi_vuelos.weather import bronze as wb
from tpi_vuelos.weather.open_meteo import RateLimiter, build_url, check_daily_budget, fetch_json

# Lo que puede fallar en una llamada y no debe cortar las demás
CALL_ERRORS = (urllib.error.URLError, TimeoutError, ConnectionError, ValueError)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--catalog", default="", help="Catálogo (vacío = el de config/base.toml)")
    p.add_argument("--start-date", default="", help="yyyy-mm-dd (vacío = run.start_date)")
    p.add_argument("--end-date", default="", help="yyyy-mm-dd (vacío = run.end_date)")
    p.add_argument("--batch-id", default="", help="Lote de carga (vacío = id nuevo)")
    p.add_argument("--force-reload", default="false", help="true = volver a pedir lo ya cargado")
    p.add_argument("--dry-run", action="store_true", help="Solo mostrar el plan y el costo")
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
    env, w = cfg["environment"], cfg["weather"]
    catalog = env["catalog"]
    raw_table = f"{catalog}.{env['bronze_schema']}.{w['raw_table']}"
    errors_table = f"{catalog}.{env['bronze_schema']}.{w['errors_table']}"
    airports_table = f"{catalog}.{env['silver_schema']}.{w['airports_table']}"
    start = date.fromisoformat(cfg["run"]["start_date"])
    end = date.fromisoformat(cfg["run"]["end_date"])
    force = is_true(args.force_reload)
    batch_id = args.batch_id or f"manual-{new_batch_id()[:12]}"

    spark = get_spark()
    airports = wb.read_weather_airports(spark, airports_table)
    loaded = set() if force else wb.loaded_keys(spark, raw_table)
    plan = wb.plan_requests(airports, start, end, w["hourly_variables"], w["locations_per_request"], loaded)

    print(f"Bronze F2 | catálogo={catalog} | {start} a {end} | lote={batch_id} | force_reload={force}")
    print(f"  {len(airports)} aeropuertos en {airports_table}; {len(loaded)} (aeropuerto, mes) ya cargados")
    print(f"  Plan: {wb.describe_plan(plan)}")
    if not plan:
        print("  Nada para pedir: todo el rango ya está cargado.")
        return
    check_daily_budget(sum(r.weight for r in plan), w["daily_weight_budget"])
    if args.dry_run:
        print("  --dry-run: no se llama a la API ni se escribe nada.")
        return

    limiter = RateLimiter([(60, w["max_weight_per_minute"]), (3600, w["max_weight_per_hour"])])
    pending_rows: list[tuple] = []
    error_rows: list[tuple] = []
    loaded_now = 0
    for i, request in enumerate(plan, start=1):
        waited = limiter.acquire(request.weight)
        if waited:
            print(f"  (esperé {waited:.0f} s para respetar el límite de la API)")
        url = build_url(w["base_url"], request.params(w["timezone"]))
        try:
            payload = fetch_json(
                url,
                max_retries=w["max_retries"],
                backoff_seconds=w["backoff_seconds"],
                timeout=w["timeout_seconds"],
            )
            pending_rows += wb.raw_records(
                request, payload, url=url, batch_id=batch_id, ingested_at=datetime.now(timezone.utc)
            )
        except CALL_ERRORS as err:
            print(f"  ERROR en llamada {i}/{len(plan)} ({request.start:%Y-%m}): {err}")
            error_rows += wb.error_records(
                request, err, url=url, target_table=raw_table,
                batch_id=batch_id, ingested_at=datetime.now(timezone.utc),
            )
        # Se escribe cada tantas llamadas: si la corrida se corta, lo ya traído no se pierde
        if i % w["flush_every_requests"] == 0 or i == len(plan):
            wb.merge_raw(spark, pending_rows, raw_table)
            loaded_now += len(pending_rows)
            pending_rows = []
            print(f"  {i}/{len(plan)} llamadas; {loaded_now} (aeropuerto, mes) guardados")

    wb.append_errors(spark, error_rows, errors_table)
    if error_rows:
        raise RuntimeError(
            f"{len(error_rows)} (aeropuerto, mes) quedaron sin datos (ver {errors_table}). "
            "Re-ejecutar o reparar la corrida: solo se piden los que faltan."
        )
    print("  Listo.")


if __name__ == "__main__":
    main()
