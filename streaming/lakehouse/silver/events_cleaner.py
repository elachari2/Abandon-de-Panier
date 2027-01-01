"""Silver events cleaning, deduplication, quarantine, and HMAC pseudonymization (B5)."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from streaming.lakehouse.silver.config import ALLOWED_SILVER_EVENT_TYPES, SilverConfig
from streaming.lakehouse.silver.hmac_pseudonymizer import pseudonymize_column
from streaming.spark.transformations import parse_rees46_event_time

STATUS_VALID = "VALID"
STATUS_QUARANTINE = "QUARANTINE"


def clean_bronze_events(
    bronze_df: DataFrame,
    config: SilverConfig,
    hmac_secret: bytes,
) -> tuple[DataFrame, DataFrame, dict[str, int]]:
    """Clean, validate, pseudonymize, and deduplicate `bronze_events`.

    Returns `(silver_events_df, quarantine_events_df, metrics_dict)`.
    - Raw `user_id` and `user_session` are DROPPED from `silver_events_df`.
    - Invalid records (corrupt JSON, invalid price `<= 0` or `> max_price`, missing
      session/user/product/event_time, unknown event_type) are isolated into
      `quarantine_events_df` (never silently dropped).
    - Deduplication key: `(user_session_hash, product_id, event_ts)` keeping the earliest
      Kafka lineage `(source_partition, source_offset)` for deterministic idempotence.
      (Note: also collapses duplicate cross-producer replays of the same event.)
    """
    normalized = (
        bronze_df.withColumn("event_ts", parse_rees46_event_time("event_time"))
        .withColumn("event_type_norm", F.lower(F.trim(F.col("event_type"))))
        .withColumn("product_id_clean", F.col("product_id").cast("bigint"))
        .withColumn("category_id_clean", F.col("category_id").cast("bigint"))
        .withColumn("category_code_clean", F.when(F.trim(F.col("category_code")) == "", F.lit(None).cast("string")).otherwise(F.trim(F.col("category_code"))))
        .withColumn("brand_clean", F.when(F.trim(F.col("brand")) == "", F.lit(None).cast("string")).otherwise(F.lower(F.trim(F.col("brand")))))
        .withColumn("price_clean", F.round(F.col("price").cast("double"), 2))
        .withColumn("user_id_hash", pseudonymize_column(F.col("user_id"), hmac_secret))
        .withColumn("user_session_hash", pseudonymize_column(F.col("user_session"), hmac_secret))
        .withColumn("processing_timestamp", F.current_timestamp())
    )

    reason_parts = [
        F.when(F.col("record_status") != F.lit("VALID"), F.coalesce(F.col("error_reason"), F.lit("bronze_invalid"))),
        F.when(F.col("event_ts").isNull(), F.lit("invalid_or_missing_event_time")),
        F.when(
            F.col("event_type_norm").isNull() | (~F.col("event_type_norm").isin(*ALLOWED_SILVER_EVENT_TYPES)),
            F.lit("invalid_event_type"),
        ),
        F.when(F.col("product_id_clean").isNull() | (F.col("product_id_clean") <= 0), F.lit("invalid_product_id")),
        F.when(F.col("user_id_hash").isNull(), F.lit("missing_user_id")),
        F.when(F.col("user_session_hash").isNull(), F.lit("missing_user_session")),
        F.when(F.col("price_clean").isNull() | F.isnan(F.col("price_clean")), F.lit("missing_or_nan_price")),
        F.when(F.col("price_clean") < 0.0, F.lit("negative_price")),
        F.when(F.col("price_clean") == 0.0, F.lit("zero_price")),
        F.when(F.col("price_clean") > F.lit(config.max_price_inclusive), F.lit("price_above_max_threshold")),
    ]
    error_reason = F.concat_ws(";", *reason_parts)

    annotated = normalized.withColumn(
        "quality_error_reason",
        F.when(error_reason == "", F.lit(None).cast("string")).otherwise(error_reason),
    )

    # Split valid candidates vs quarantine
    valid_candidates = annotated.filter(F.col("quality_error_reason").isNull())
    quarantine_invalid = annotated.filter(F.col("quality_error_reason").isNotNull()).select(
        F.col("event_time"),
        F.col("event_type"),
        F.col("product_id"),
        F.col("price"),
        F.col("user_id_hash"),
        F.col("user_session_hash"),
        F.col("raw_value"),
        F.col("quality_error_reason").alias("error_reason"),
        F.lit(STATUS_QUARANTINE).alias("quality_status"),
        F.col("source_topic"),
        F.col("source_partition"),
        F.col("source_offset"),
        F.col("ingestion_timestamp"),
        F.col("processing_timestamp"),
    )

    # Deterministic deduplication on (user_session_hash, product_id, event_time)
    # Wait: preserve legitimate different event_type at exact same second on same product?
    # Cahier des charges specifies triplet (session, product, timestamp), so we strictly use it
    # and keep the row with earliest (event_type priority: view < cart < purchase? Or earliest Kafka offset)
    # Keeping earliest Kafka offset is deterministic, auditable, and matches idempotent replay.
    dedup_window = Window.partitionBy("user_session_hash", "product_id_clean", "event_ts").orderBy(
        F.col("source_partition").asc(),
        F.col("source_offset").asc(),
    )
    ranked = valid_candidates.withColumn("_rn", F.row_number().over(dedup_window))

    silver_events = ranked.filter(F.col("_rn") == 1).select(
        F.col("event_ts").alias("event_time"),
        F.col("event_type_norm").alias("event_type"),
        F.col("product_id_clean").alias("product_id"),
        F.col("category_id_clean").alias("category_id"),
        F.col("category_code_clean").alias("category_code"),
        F.col("brand_clean").alias("brand"),
        F.col("price_clean").alias("price"),
        F.col("user_id_hash"),
        F.col("user_session_hash"),
        F.col("source_topic"),
        F.col("source_partition"),
        F.col("source_offset"),
        F.col("ingestion_timestamp"),
        F.col("processing_timestamp"),
        F.lit(STATUS_VALID).alias("quality_status"),
    )

    # Also keep exact counts (bounded metadata, no full DataFrame collect)
    total_input = int(bronze_df.count())
    invalid_count = int(quarantine_invalid.count())
    valid_before_dedup = total_input - invalid_count
    silver_count = int(silver_events.count())
    duplicates_removed = valid_before_dedup - silver_count

    metrics = {
        "bronze_input_rows": total_input,
        "quarantined_rows": invalid_count,
        "valid_before_dedup": valid_before_dedup,
        "duplicates_removed": duplicates_removed,
        "silver_events_rows": silver_count,
    }
    return silver_events, quarantine_invalid, metrics
