"""F1 -> Bronze: CSV de Kaggle tal como llegan, con Auto Loader.

Auto Loader guarda en su checkpoint qué archivos ya procesó, así que re-ejecutar
no vuelve a cargar los mismos archivos (exactly-once). Todas las columnas se leen
como texto para conservar el dato original; lo que no encaja en el esquema queda
en `_rescued_data` y se copia a bronze.ingestion_errors.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from flights_pipeline.common.audit import INGESTION_ERRORS_TABLE, LOAD_LOG_TABLE
from flights_pipeline.common.delta_io import set_comments
from flights_pipeline.config import PipelineConfig

SOURCE = "kaggle_usdot_flight_delays"
ENTITIES = ("flights", "airlines", "airports")


def _write_batch(cfg: PipelineConfig, entity: str, target: str, app_id: str):
    def handler(batch: DataFrame, batch_id: int) -> None:
        batch = batch.withColumn("_microbatch_id", F.lit(batch_id))
        # txnAppId/txnVersion: si se reintenta el mismo micro-batch, Delta lo ignora.
        (
            batch.write.format("delta")
            .mode("append")
            .option("txnAppId", app_id)
            .option("txnVersion", batch_id)
            .saveAsTable(target)
        )
        stats = batch.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)).alias("rescued"),
            F.concat_ws(",", F.collect_set("_source_file")).alias("files"),
        ).collect()[0]

        rescued = batch.where(F.col("_rescued_data").isNotNull()).select(
            F.lit(cfg.run_id).alias("run_id"),
            F.lit(SOURCE).alias("source"),
            F.lit(entity).alias("entity"),
            F.lit("rescued_data").alias("error_type"),
            F.concat(F.lit("Fila con datos fuera de esquema en "), F.col("_source_file")).alias("error_message"),
            F.to_json(F.struct("*")).alias("payload"),
            F.current_timestamp().alias("logged_at"),
        )
        if stats["rescued"]:
            rescued.write.mode("append").saveAsTable(cfg.table("bronze", INGESTION_ERRORS_TABLE))

        batch.sparkSession.createDataFrame(
            [(cfg.run_id, SOURCE, entity, target, int(stats["rows"] or 0), f"files={stats['files']}")],
            "run_id string, source string, entity string, target_table string, rows_written long, detail string",
        ).withColumn("logged_at", F.current_timestamp()).write.mode("append").saveAsTable(
            cfg.table("bronze", LOAD_LOG_TABLE)
        )

    return handler


def ingest_entity(spark: SparkSession, cfg: PipelineConfig, entity: str) -> None:
    if entity not in ENTITIES:
        raise ValueError(f"Entidad desconocida: {entity}")
    source_dir = cfg.landing_path("kaggle_dir", entity)
    checkpoint = cfg.landing_path("checkpoints_dir", f"bronze_{entity}")
    target = cfg.table("bronze", entity)

    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")  # todo como string
        .option("cloudFiles.schemaLocation", f"{checkpoint}/schema")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .option("pathGlobFilter", "*.csv")
        .load(source_dir)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_source_file_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
            F.lit(cfg.run_id).alias("_batch_id"),
        )
    )
    query = (
        stream.writeStream.foreachBatch(_write_batch(cfg, entity, target, app_id=f"bronze_{entity}"))
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    if spark.catalog.tableExists(target):
        set_comments(
            spark,
            target,
            f"Bronze: {entity}.csv de Kaggle '2015 Flight Delays and Cancellations' (USDOT, CC0), "
            "sin transformar. Todas las columnas como texto.",
            {
                "_source_file": "Ruta del archivo de origen en el volumen de landing",
                "_source_file_modified_at": "Fecha de modificación del archivo de origen",
                "_ingested_at": "Momento de la ingesta",
                "_batch_id": "run_id del Job que hizo la carga",
                "_microbatch_id": "Micro-batch de Auto Loader",
                "_rescued_data": "Datos que no encajaron en el esquema (JSON)",
            },
        )
