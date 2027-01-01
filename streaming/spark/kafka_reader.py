"""Reusable PySpark Kafka source reader for streaming and batch modes (Ticket B3)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from streaming.spark.config import SparkStreamingConfig


def read_kafka_stream(
    spark: SparkSession,
    config: SparkStreamingConfig,
    topic: str,
) -> DataFrame:
    """Open a Structured Streaming DataFrame reading raw Kafka records from `topic`."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", config.starting_offsets)
        .option("maxOffsetsPerTrigger", str(config.max_offsets_per_trigger))
        .option("failOnDataLoss", str(config.fail_on_data_loss).lower())
        .load()
    )


def read_kafka_batch(
    spark: SparkSession,
    config: SparkStreamingConfig,
    topic: str,
    starting_offsets: str = "earliest",
    ending_offsets: str = "latest",
) -> DataFrame:
    """Open a bounded batch DataFrame reading Kafka records from `topic` (audit/tests)."""
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("endingOffsets", ending_offsets)
        .option("failOnDataLoss", str(config.fail_on_data_loss).lower())
        .load()
    )
