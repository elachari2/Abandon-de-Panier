"""Silver products CDC processor with ordering & idempotent Delta MERGE (Ticket B5).

Handles Debezium `c`, `u`, `d`, `r` events and excludes `TOMBSTONE` rows from the
product state table (tombstones remain preserved in Bronze).
Orders changes by `(source.lsn, ts_ms, source_offset)` so older updates NEVER overwrite
newer ones.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streaming.lakehouse.delta_tables import is_delta_table
from streaming.spark.transformations import parse_debezium_zoned_ts

SILVER_PRODUCTS_SCHEMA = StructType(
    [
        StructField("product_id", LongType(), False),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True),
        StructField("is_active", BooleanType(), False),
        StructField("last_op", StringType(), False),
        StructField("source_lsn", LongType(), True),
        StructField("source_ts_ms", LongType(), True),
        StructField("processing_timestamp", TimestampType(), False),
    ]
)


def build_silver_products_updates(bronze_cdc_df: DataFrame) -> tuple[DataFrame, DataFrame, dict[str, int]]:
    """Compute latest ordered state per `product_id` from `bronze_products_cdc`."""
    total_input = int(bronze_cdc_df.count())
    tombstones_count = int(bronze_cdc_df.filter(F.col("is_tombstone") == F.lit(True)).count())

    quarantine_cdc = bronze_cdc_df.filter(F.col("record_status") == F.lit("INVALID")).select(
        "kafka_key",
        "raw_value",
        "op",
        "product_id",
        "error_reason",
        "source_topic",
        "source_partition",
        "source_offset",
        "ingestion_timestamp",
        F.current_timestamp().alias("processing_timestamp"),
    )
    invalid_count = int(quarantine_cdc.count())

    # Only VALID non-tombstone CDC events (c, u, r, d) participate in catalog state
    valid_cdc = bronze_cdc_df.filter(
        (F.col("record_status") == F.lit("VALID"))
        & (F.col("is_tombstone") == F.lit(False))
        & F.col("product_id").isNotNull()
        & F.col("op").isin("c", "u", "r", "d")
    )

    normalized = valid_cdc.select(
        F.col("product_id").cast("bigint").alias("product_id"),
        F.col("after.category_id").cast("bigint").alias("category_id"),
        F.col("after.category_code").alias("category_code"),
        F.when(F.trim(F.col("after.brand")) == "", F.lit(None).cast("string")).otherwise(
            F.lower(F.trim(F.col("after.brand")))
        ).alias("brand"),
        F.round(F.col("after.price").cast("double"), 2).alias("price"),
        F.coalesce(F.col("after.currency"), F.lit("EUR")).alias("currency"),
        parse_debezium_zoned_ts(F.col("after.created_at")).alias("created_at"),
        parse_debezium_zoned_ts(F.col("after.updated_at")).alias("updated_at"),
        F.when(F.col("op") == F.lit("d"), F.lit(False)).otherwise(F.lit(True)).alias("is_active"),
        F.col("op").alias("last_op"),
        F.col("source.lsn").cast("bigint").alias("source_lsn"),
        F.col("ts_ms").cast("bigint").alias("source_ts_ms"),
        F.col("source_offset").cast("bigint").alias("source_offset"),
        F.current_timestamp().alias("processing_timestamp"),
    )

    # Order strictly by newest Debezium source change (lsn -> ts_ms -> offset)
    latest_window = Window.partitionBy("product_id").orderBy(
        F.col("source_lsn").desc_nulls_last(),
        F.col("source_ts_ms").desc_nulls_last(),
        F.col("source_offset").desc_nulls_last(),
    )
    latest_df = (
        normalized.withColumn("_rn", F.row_number().over(latest_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "source_offset")
    )

    metrics = {
        "bronze_cdc_rows": total_input,
        "tombstones_skipped_from_state": tombstones_count,
        "quarantined_cdc_rows": invalid_count,
        "distinct_products_updated": int(latest_df.count()),
    }
    return latest_df, quarantine_cdc, metrics


def merge_silver_products(
    spark: SparkSession,
    updates_df: DataFrame,
    target_path: str,
) -> dict[str, int]:
    """Idempotent Delta MERGE into `silver_products` guarding against stale updates."""
    from pathlib import Path

    path_obj = Path(target_path)
    path_obj.mkdir(parents=True, exist_ok=True)
    if not is_delta_table(path_obj):
        empty = spark.createDataFrame([], schema=SILVER_PRODUCTS_SCHEMA)
        empty.write.format("delta").mode("ignore").save(target_path)

    from delta.tables import DeltaTable

    target = DeltaTable.forPath(spark, target_path)
    # Apply update ONLY if incoming change is strictly newer (or same LSN/ts for idempotence)
    newer_cond = (
        "coalesce(src.source_lsn, -1) > coalesce(tgt.source_lsn, -1) "
        "OR (coalesce(src.source_lsn, -1) = coalesce(tgt.source_lsn, -1) "
        "AND coalesce(src.source_ts_ms, -1) >= coalesce(tgt.source_ts_ms, -1))"
    )
    # On DELETE (`is_active = false`), keep previous non-null catalog metadata (REPLICA IDENTITY DEFAULT)
    # and simply mark the product inactive with latest timestamps/LSN.
    (
        target.alias("tgt")
        .merge(updates_df.alias("src"), "tgt.product_id = src.product_id")
        .whenMatchedUpdate(
            condition=newer_cond,
            set={
                "category_id": "CASE WHEN src.is_active THEN src.category_id ELSE tgt.category_id END",
                "category_code": "CASE WHEN src.is_active THEN src.category_code ELSE tgt.category_code END",
                "brand": "CASE WHEN src.is_active THEN src.brand ELSE tgt.brand END",
                "price": "CASE WHEN src.is_active THEN src.price ELSE tgt.price END",
                "currency": "CASE WHEN src.is_active THEN src.currency ELSE tgt.currency END",
                "created_at": "coalesce(tgt.created_at, src.created_at)",
                "updated_at": "coalesce(src.updated_at, tgt.updated_at)",
                "is_active": "src.is_active",
                "last_op": "src.last_op",
                "source_lsn": "src.source_lsn",
                "source_ts_ms": "src.source_ts_ms",
                "processing_timestamp": "src.processing_timestamp",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    final_df = spark.read.format("delta").load(target_path)
    total = int(final_df.count())
    active = int(final_df.filter(F.col("is_active") == F.lit(True)).count())
    return {"silver_products_total": total, "active_products": active, "inactive_products": total - active}
