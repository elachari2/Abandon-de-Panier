"""REES46 raw events processor for Spark Structured Streaming (Ticket B3)."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from streaming.spark.schemas.rees46_schema import REES46_EVENT_SCHEMA
from streaming.spark.transformations import attach_kafka_metadata, parse_rees46_event_time
from streaming.spark.validators import (
    STATUS_INVALID,
    STATUS_VALID,
    build_rees46_error_reason,
)

# Wrap the strict 9-column REES46 schema with Spark's corrupt-record capture column
# so malformed JSON is explicitly distinguished from valid JSON with missing fields.
_REES46_PARSE_SCHEMA = StructType(
    list(REES46_EVENT_SCHEMA.fields) + [StructField("_corrupt_record", StringType(), True)]
)
_JSON_PARSE_OPTS = {
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": "_corrupt_record",
}


def transform_rees46_stream(kafka_df: DataFrame) -> DataFrame:
    """Deserialize, validate, and annotate raw Kafka events from `ecommerce.raw.events`.

    Keeps the exact 9 REES46 columns + `event_ts` + technical metadata + explicit
    `validation_status` (`VALID` / `INVALID`) and `error_reason`.
    Never invents event IDs, never drops events just because they share a session.
    """
    with_meta = attach_kafka_metadata(kafka_df)
    parsed = with_meta.withColumn(
        "parsed_event",
        F.from_json(F.col("raw_value"), _REES46_PARSE_SCHEMA, _JSON_PARSE_OPTS),
    )

    expanded = parsed.select(
        "kafka_key",
        "raw_value",
        "source_topic",
        "source_partition",
        "source_offset",
        "kafka_timestamp",
        "processing_timestamp",
        "parsed_event",
        F.col("parsed_event._corrupt_record").alias("_corrupt_record"),
        F.col("parsed_event.event_time").alias("event_time"),
        F.col("parsed_event.event_type").alias("event_type"),
        F.col("parsed_event.product_id").alias("product_id"),
        F.col("parsed_event.category_id").alias("category_id"),
        F.col("parsed_event.category_code").alias("category_code"),
        F.col("parsed_event.brand").alias("brand"),
        F.col("parsed_event.price").alias("price"),
        F.col("parsed_event.user_id").alias("user_id"),
        F.col("parsed_event.user_session").alias("user_session"),
    ).withColumn("event_ts", parse_rees46_event_time("event_time"))

    validated = expanded.withColumn("error_reason", build_rees46_error_reason()).withColumn(
        "validation_status",
        F.when(F.col("error_reason").isNull(), F.lit(STATUS_VALID)).otherwise(
            F.lit(STATUS_INVALID)
        ),
    )
    return validated.drop("parsed_event", "_corrupt_record")


def process_rees46_events(kafka_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split REES46 stream into `(valid_df, invalid_df)` without blocking on bad rows."""
    classified = transform_rees46_stream(kafka_df)
    valid_df = classified.filter(F.col("validation_status") == F.lit(STATUS_VALID))
    invalid_df = classified.filter(F.col("validation_status") == F.lit(STATUS_INVALID))
    return valid_df, invalid_df
