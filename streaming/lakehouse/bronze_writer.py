"""Bronze DataFrame builders and Delta Lake streaming writers (Ticket B4).

Reuses `streaming/spark/` schemas and metadata helpers without duplicating logic.
Explicit schema evolution policy: `mergeSchema=false` by default (`strict`).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.types import StringType, StructField, StructType

from streaming.lakehouse.bronze_validators import (
    STATUS_INVALID,
    STATUS_TOMBSTONE,
    STATUS_VALID,
    bronze_cdc_error_reason,
    bronze_events_error_reason,
)
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.spark.schemas.debezium_schema import (
    DEBEZIUM_KEY_SCHEMA,
    DEBEZIUM_PRODUCTS_ENVELOPE_SCHEMA,
)
from streaming.spark.schemas.rees46_schema import REES46_EVENT_SCHEMA
from streaming.spark.transformations import attach_kafka_metadata

_REES46_PARSE_SCHEMA = StructType(
    list(REES46_EVENT_SCHEMA.fields) + [StructField("_corrupt_record", StringType(), True)]
)
_DEBEZIUM_PARSE_SCHEMA = StructType(
    list(DEBEZIUM_PRODUCTS_ENVELOPE_SCHEMA.fields)
    + [StructField("_corrupt_record", StringType(), True)]
)
_JSON_PARSE_OPTS = {
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": "_corrupt_record",
}


def prepare_bronze_events_df(kafka_df: DataFrame) -> DataFrame:
    """Transform raw Kafka records from `ecommerce.raw.events` into Bronze schema.

    Preserves all 9 REES46 fields verbatim + raw JSON + Kafka lineage metadata.
    Zero Silver transformations (no deduplication, no pseudonymization, no ML features).
    """
    with_meta = attach_kafka_metadata(kafka_df)
    parsed = with_meta.withColumn(
        "parsed_event",
        F.from_json(F.col("raw_value"), _REES46_PARSE_SCHEMA, _JSON_PARSE_OPTS),
    )

    projected = parsed.select(
        F.col("parsed_event.event_time").alias("event_time"),
        F.col("parsed_event.event_type").alias("event_type"),
        F.col("parsed_event.product_id").alias("product_id"),
        F.col("parsed_event.category_id").alias("category_id"),
        F.col("parsed_event.category_code").alias("category_code"),
        F.col("parsed_event.brand").alias("brand"),
        F.col("parsed_event.price").alias("price"),
        F.col("parsed_event.user_id").alias("user_id"),
        F.col("parsed_event.user_session").alias("user_session"),
        F.col("raw_value"),
        F.col("kafka_key"),
        F.col("parsed_event"),
        F.col("parsed_event._corrupt_record").alias("_corrupt_record"),
        F.col("processing_timestamp").alias("ingestion_timestamp"),
        F.to_date(F.col("processing_timestamp")).alias("ingestion_date"),
        F.col("source_topic"),
        F.col("source_partition").cast("int").alias("source_partition"),
        F.col("source_offset").cast("bigint").alias("source_offset"),
        F.col("kafka_timestamp"),
    )

    return (
        projected.withColumn("error_reason", bronze_events_error_reason())
        .withColumn(
            "record_status",
            F.when(F.col("error_reason").isNull(), F.lit(STATUS_VALID)).otherwise(
                F.lit(STATUS_INVALID)
            ),
        )
        .select(
            "event_time",
            "event_type",
            "product_id",
            "category_id",
            "category_code",
            "brand",
            "price",
            "user_id",
            "user_session",
            "raw_value",
            "kafka_key",
            "record_status",
            "error_reason",
            "ingestion_timestamp",
            "ingestion_date",
            "source_topic",
            "source_partition",
            "source_offset",
            "kafka_timestamp",
        )
    )


def prepare_bronze_products_cdc_df(kafka_df: DataFrame) -> DataFrame:
    """Transform raw Kafka records from `cdc.public.products` into lossless Bronze schema.

    Preserves `schema_json`, `payload_json`, `op`, `before`, `after`, `source`, `ts_ms`,
    `transaction_json`, raw JSON value, and Kafka metadata.
    Tombstones (`value IS NULL`) are explicitly stored with `is_tombstone=true` and
    `record_status='TOMBSTONE'` (never silently dropped or misclassified as errors).
    """
    with_meta = attach_kafka_metadata(kafka_df)
    parsed = (
        with_meta.withColumn("is_tombstone", F.col("raw_value").isNull())
        .withColumn("parsed_key", F.from_json(F.col("kafka_key"), DEBEZIUM_KEY_SCHEMA))
        .withColumn(
            "envelope",
            F.when(
                F.col("is_tombstone"),
                F.lit(None).cast(_DEBEZIUM_PARSE_SCHEMA),
            ).otherwise(F.from_json(F.col("raw_value"), _DEBEZIUM_PARSE_SCHEMA, _JSON_PARSE_OPTS)),
        )
    )

    projected = parsed.select(
        F.col("kafka_key"),
        F.col("raw_value"),
        F.when(F.col("is_tombstone"), F.lit(None).cast("string")).otherwise(
            F.get_json_object(F.col("raw_value"), "$.schema")
        ).alias("schema_json"),
        F.when(F.col("is_tombstone"), F.lit(None).cast("string")).otherwise(
            F.get_json_object(F.col("raw_value"), "$.payload")
        ).alias("payload_json"),
        F.col("envelope.payload.op").alias("op"),
        F.coalesce(
            F.col("envelope.payload.after.product_id"),
            F.col("envelope.payload.before.product_id"),
            F.col("parsed_key.payload.product_id"),
        ).alias("product_id"),
        F.col("envelope.payload.before").alias("before"),
        F.col("envelope.payload.after").alias("after"),
        F.col("envelope.payload.source").alias("source"),
        F.col("envelope.payload.ts_ms").alias("ts_ms"),
        F.when(F.col("is_tombstone"), F.lit(None).cast("string")).otherwise(
            F.get_json_object(F.col("raw_value"), "$.payload.transaction")
        ).alias("transaction_json"),
        F.col("is_tombstone"),
        F.col("envelope._corrupt_record").alias("_corrupt_record"),
        F.col("processing_timestamp").alias("ingestion_timestamp"),
        F.to_date(F.col("processing_timestamp")).alias("ingestion_date"),
        F.col("source_topic"),
        F.col("source_partition").cast("int").alias("source_partition"),
        F.col("source_offset").cast("bigint").alias("source_offset"),
        F.col("kafka_timestamp"),
    )

    return (
        projected.withColumn(
            "error_reason",
            F.when(F.col("is_tombstone"), F.lit(None).cast("string")).otherwise(
                bronze_cdc_error_reason()
            ),
        )
        .withColumn(
            "record_status",
            F.when(F.col("is_tombstone"), F.lit(STATUS_TOMBSTONE))
            .when(F.col("error_reason").isNull(), F.lit(STATUS_VALID))
            .otherwise(F.lit(STATUS_INVALID)),
        )
        .select(
            "kafka_key",
            "raw_value",
            "schema_json",
            "payload_json",
            "op",
            "product_id",
            "before",
            "after",
            "source",
            "ts_ms",
            "transaction_json",
            "is_tombstone",
            "record_status",
            "error_reason",
            "ingestion_timestamp",
            "ingestion_date",
            "source_topic",
            "source_partition",
            "source_offset",
            "kafka_timestamp",
        )
    )


def start_bronze_delta_stream(
    bronze_df: DataFrame,
    query_name: str,
    target_path: str,
    checkpoint_dir: str,
    config: DeltaLakeConfig,
    available_now: bool = True,
) -> StreamingQuery:
    """Start an append-mode Delta Lake Structured Streaming query with an isolated checkpoint."""
    trigger_kwargs = (
        {"availableNow": True}
        if available_now
        else {"processingTime": config.trigger_interval}
    )
    return (
        bronze_df.writeStream.queryName(query_name)
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_dir)
        .option("mergeSchema", str(config.merge_schema).lower())
        .partitionBy("ingestion_date")
        .trigger(**trigger_kwargs)
        .start(target_path)
    )
