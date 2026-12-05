"""Silver: feriados de EE.UU. (F3, opcional)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from flights_pipeline.common.delta_io import replace_range, set_comments
from flights_pipeline.common.quality import Check, run_checks
from flights_pipeline.config import PipelineConfig

HOLIDAY_SCHEMA = T.ArrayType(
    T.StructType(
        [
            T.StructField("date", T.StringType()),
            T.StructField("localName", T.StringType()),
            T.StructField("name", T.StringType()),
            T.StructField("global", T.BooleanType()),
            T.StructField("counties", T.ArrayType(T.StringType())),
            T.StructField("types", T.ArrayType(T.StringType())),
        ]
    )
)


def transform_holidays(bronze: DataFrame) -> DataFrame:
    items = bronze.select(F.explode(F.from_json("response_json", HOLIDAY_SCHEMA)).alias("h"))
    df = items.select(
        F.to_date("h.date").alias("holiday_date"),
        F.col("h.name").alias("holiday_name"),
        F.col("h.localName").alias("local_name"),
        F.coalesce(F.col("h.global"), F.lit(False)).alias("is_federal"),
        F.array_join("h.types", ",").alias("holiday_types"),
    )
    # Puede haber dos feriados el mismo día (federal y estatal): uno por fecha, priorizando el federal.
    return (
        df.groupBy("holiday_date")
        .agg(
            F.max("is_federal").alias("is_federal"),
            F.concat_ws(" / ", F.sort_array(F.collect_set("holiday_name"))).alias("holiday_name"),
            F.concat_ws(" / ", F.sort_array(F.collect_set("local_name"))).alias("local_name"),
            F.concat_ws(",", F.sort_array(F.collect_set("holiday_types"))).alias("holiday_types"),
        )
    )


def build_holidays(spark: SparkSession, cfg: PipelineConfig) -> None:
    df = transform_holidays(spark.table(cfg.table("bronze", "holidays_raw")))
    run_checks(
        spark, cfg, df, "silver.holidays",
        [Check("date_parsed", "holiday_date IS NULL")], unique_key=["holiday_date"],
    )
    target = cfg.table("silver", "holidays")
    replace_range(spark, df, target, "holiday_date", cfg.start_iso, cfg.end_iso)
    set_comments(
        spark, target, "Silver: feriados públicos de EE.UU. (Nager.Date), uno por fecha.",
        {"is_federal": "True si es feriado nacional (global) y no solo de algunos estados"},
    )
