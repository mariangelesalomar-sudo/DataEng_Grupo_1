"""F3 (opcional) -> Bronze: feriados federales de EE.UU. desde Nager.Date."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flights_pipeline.common.audit import log_ingestion_errors, log_load
from flights_pipeline.common.delta_io import merge_upsert, set_comments
from flights_pipeline.config import PipelineConfig
from flights_pipeline.sources.http import HttpError, get_with_retry
from flights_pipeline.sources.nager import holidays_url, validate_holidays

SOURCE = "nager_date"
TABLE = "holidays_raw"


def ingest_holidays(spark: SparkSession, cfg: PipelineConfig, session=None) -> int:
    import requests

    session = session or requests.Session()
    template = cfg.section("nager")["url"]
    rows, errors = [], []
    for year in range(cfg.start_date.year, cfg.end_date.year + 1):
        url = holidays_url(template, year)
        try:
            response = get_with_retry(session, url, max_retries=3, backoff_seconds=5)
            validate_holidays(response.json())
        except (HttpError, ValueError) as exc:
            errors.append(("api_error", str(exc)[:2000], url))
            continue
        raw_path = cfg.landing_path("holidays_dir", f"year={year}", f"run_id={cfg.run_id}.json")
        os.makedirs(os.path.dirname(raw_path), exist_ok=True)
        with open(raw_path, "w", encoding="utf-8") as fh:
            fh.write(response.text)
        rows.append((year, url, response.text, raw_path))

    log_ingestion_errors(spark, cfg, SOURCE, "holidays", errors)
    target = cfg.table("bronze", TABLE)
    if rows:
        df = spark.createDataFrame(
            rows, "year int, request_url string, response_json string, _source_file string"
        ).withColumn("_ingested_at", F.current_timestamp()).withColumn("_batch_id", F.lit(cfg.run_id))
        merge_upsert(spark, df, target, ["year"])
        set_comments(spark, target, "Bronze: respuesta JSON de Nager.Date (feriados públicos de EE.UU.) por año.")
    log_load(spark, cfg, SOURCE, "holidays", target, len(rows), f"failed={len(errors)}")
    if errors:
        raise RuntimeError(f"Fallaron {len(errors)} llamadas a Nager.Date: {errors[0][1]}")
    return len(rows)
