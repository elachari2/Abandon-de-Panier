"""Debezium PostgreSQL CDC processor for `cdc.public.products` (Ticket B3).

Properly parses the full `{schema, payload}` envelope emitted by Kafka Connect:
- `payload.op` (`c`, `u`, `d`, `r`)
- `payload.before` (may be null on UPDATE under `REPLICA IDENTITY DEFAULT`)
- `payload.after` (null on DELETE)
- `payload.source` (`db`, `schema`, `table`, `lsn`, `txId`, `snapshot`)
- `payload.ts_ms`
- Handles Kafka tombstones (`value IS NULL`) explicitly with `validation_status = 'TOMBSTONE'`.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from streaming.spark.schemas.debezium_schema import (
    DEBEZIUM_KEY_SCHEMA,
    DEBEZIUM_PRODUCTS_ENVELOPE_SCHEMA,
)
from streaming.spark.transformations import attach_kafka_metadata, parse_debezium_zoned_ts
from streaming.spark.validators import (
    STATUS_INVALID,
    STATUS_TOMBSTONE,
    STATUS_VALID,
    build_cdc_error_reason,
)

_DEBEZIUM_PARSE_SCHEMA = StructType(
    list(DEBEZIUM_PRODUCTS_ENVELOPE_SCHEMA.fields) + [StructField("_corrupt_record", StringType(), True)]
)
_JSON_PARSE_OPTS = {
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": "_corrupt_record",
}


def transform_products_cdc_stream(kafka_df: DataFrame) -> DataFrame:
    """Deserialize, validate, and classify Debezium CDC records (`VALID`/`INVALID`/`TOMBSTONE`)."""
    with_meta = attach_kafka_metadata(kafka_df)

    parsed = (
        with_meta.withColumn("is_tombstone", F.col("raw_value").isNull())
        .withColumn(
            "parsed_key",
            F.from_json(F.col("kafka_key"), DEBEZIUM_KEY_SCHEMA),
        )
        .withColumn(
            "envelope",
            F.when(
                F.col("is_tombstone"),
                F.lit(None).cast(_DEBEZIUM_PARSE_SCHEMA),
            ).otherwise(F.from_json(F.col("raw_value"), _DEBEZIUM_PARSE_SCHEMA, _JSON_PARSE_OPTS)),
        )
    )

    extracted = parsed.select(
        "kafka_key",
        "raw_value",
        "source_topic",
        "source_partition",
        "source_offset",
        "kafka_timestamp",
        "processing_timestamp",
        "is_tombstone",
        "envelope",
        F.col("envelope._corrupt_record").alias("_corrupt_record"),
        F.col("parsed_key.payload.product_id").alias("key_product_id"),
        F.col("envelope.payload.op").alias("cdc_op"),
        F.col("envelope.payload.ts_ms").alias("cdc_ts_ms"),
        F.col("envelope.payload.before").alias("before"),
        F.col("envelope.payload.after").alias("after"),
        F.col("envelope.payload.source.db").alias("source_db"),
        F.col("envelope.payload.source.schema").alias("source_schema"),
        F.col("envelope.payload.source.table").alias("source_table"),
        F.col("envelope.payload.source.lsn").alias("source_lsn"),
        F.col("envelope.payload.source.txId").alias("source_tx_id"),
        F.col("envelope.payload.source.snapshot").alias("source_snapshot"),
    )

    enriched = (
        extracted.withColumn(
            "cdc_product_id",
            F.coalesce(
                F.col("after.product_id"),
                F.col("before.product_id"),
                F.col("key_product_id"),
            ),
        )
        .withColumn(
            "cdc_event_ts",
            F.when(
                F.col("cdc_ts_ms").isNotNull(),
                F.to_timestamp(F.col("cdc_ts_ms") / F.lit(1000.0)),
            ),
        )
        .withColumn("category_id", F.col("after.category_id"))
        .withColumn("category_code", F.col("after.category_code"))
        .withColumn("brand", F.col("after.brand"))
        .withColumn("price", F.col("after.price"))
        .withColumn("currency", F.col("after.currency"))
        .withColumn("product_created_at", parse_debezium_zoned_ts(F.col("after.created_at")))
        .withColumn("product_updated_at", parse_debezium_zoned_ts(F.col("after.updated_at")))
    )

    classified = enriched.withColumn(
        "error_reason",
        F.when(F.col("is_tombstone"), F.lit(None).cast("string"))
        .when(F.col("_corrupt_record").isNotNull(), F.lit("deserialization_error"))
        .otherwise(build_cdc_error_reason()),
    ).withColumn(
        "validation_status",
        F.when(F.col("is_tombstone"), F.lit(STATUS_TOMBSTONE))
        .when(F.col("error_reason").isNull(), F.lit(STATUS_VALID))
        .otherwise(F.lit(STATUS_INVALID)),
    )

    return classified.drop("envelope", "_corrupt_record")


def process_products_cdc(kafka_df: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Split CDC stream into `(valid_df, tombstone_df, invalid_df)`."""
    classified = transform_products_cdc_stream(kafka_df)
    valid_df = classified.filter(F.col("validation_status") == F.lit(STATUS_VALID))
    tombstone_df = classified.filter(F.col("validation_status") == F.lit(STATUS_TOMBSTONE))
    invalid_df = classified.filter(F.col("validation_status") == F.lit(STATUS_INVALID))
    return valid_df, tombstone_df, invalid_df
