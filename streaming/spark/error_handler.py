"""Error isolation and DLQ envelope builder compatible with `ecommerce.dlq.events` (B3)."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_dlq_dataframe(invalid_df: DataFrame, error_type: str = "validation_error") -> DataFrame:
    """Format rejected records for safe logging or reuse of `ecommerce.dlq.events`.

    Preserves source topic, partition, offset, error type, reason, and original message
    without adding any secrets or sensitive data.
    """
    dlq_payload = F.to_json(
        F.struct(
            F.col("source_topic"),
            F.col("source_partition"),
            F.col("source_offset"),
            F.lit(error_type).alias("error_type"),
            F.col("error_reason"),
            F.col("processing_timestamp").cast("string").alias("detected_at_utc"),
            F.col("raw_value").alias("raw_message"),
        )
    )
    return invalid_df.select(
        F.col("kafka_key").alias("key"),
        dlq_payload.alias("value"),
        F.col("source_topic"),
        F.col("source_partition"),
        F.col("source_offset"),
        F.col("error_reason"),
    )


def write_dlq_to_kafka(
    dlq_df: DataFrame,
    bootstrap_servers: str,
    dlq_topic: str,
) -> None:
    """Publish a micro-batch DataFrame of rejected records into Kafka DLQ topic."""
    if dlq_df.rdd.isEmpty():
        return
    (
        dlq_df.select(
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
        )
        .write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", dlq_topic)
        .save()
    )
