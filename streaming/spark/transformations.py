"""Reusable timestamp & metadata transformations for Spark Structured Streaming (B3).

Strictly separates event time, Kafka broker timestamp, Debezium `ts_ms`, and Spark
processing timestamp. Never creates future-leaking predictive features.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def parse_rees46_event_time(col_name: str = "event_time") -> Column:
    """Parse REES46 UTC timestamps (`yyyy-MM-dd HH:mm:ss UTC` or ISO-8601)."""
    return F.coalesce(
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd HH:mm:ss 'UTC'"),
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(F.col(col_name), "yyyy-MM-dd'T'HH:mm:ssX"),
    )


def parse_debezium_zoned_ts(col_expr: Column) -> Column:
    """Parse Debezium `io.debezium.time.ZonedTimestamp` ISO-8601 UTC strings."""
    return F.to_timestamp(col_expr)


def attach_kafka_metadata(df: DataFrame) -> DataFrame:
    """Extract standard Kafka metadata columns without modifying the raw payload."""
    return df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("processing_timestamp"),
    )
