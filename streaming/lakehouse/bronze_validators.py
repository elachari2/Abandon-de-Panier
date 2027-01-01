"""Validation helpers for Delta Lake Bronze layer records (Ticket B4).

Bronze accepts and persists raw records traceably (including INVALID JSON records
and CDC TOMBSTONES) with explicit `record_status` classification. No records are
silently dropped or mutated.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

from streaming.spark.schemas.debezium_schema import ALLOWED_CDC_OPS
from streaming.spark.schemas.rees46_schema import ALLOWED_EVENT_TYPES
from streaming.spark.validators import STATUS_INVALID, STATUS_TOMBSTONE, STATUS_VALID

__all__ = [
    "STATUS_VALID",
    "STATUS_INVALID",
    "STATUS_TOMBSTONE",
    "bronze_events_error_reason",
    "bronze_cdc_error_reason",
]


def bronze_events_error_reason() -> Column:
    """Classify Bronze REES46 rows without altering raw fields."""
    checks = [
        F.when(F.col("event_time").isNull(), F.lit("missing_event_time")),
        F.when(
            F.col("event_type").isNull() | (~F.col("event_type").isin(*ALLOWED_EVENT_TYPES)),
            F.lit("invalid_event_type"),
        ),
        F.when(F.col("product_id").isNull() | (F.col("product_id") <= 0), F.lit("invalid_product_id")),
        F.when(F.col("user_id").isNull() | (F.col("user_id") <= 0), F.lit("invalid_user_id")),
        F.when(
            F.col("price").isNull() | F.isnan(F.col("price")) | (F.col("price") < 0.0),
            F.lit("invalid_price"),
        ),
    ]
    joined = F.concat_ws(";", *checks)
    return (
        F.when(F.col("raw_value").isNull() | (F.trim(F.col("raw_value")) == ""), F.lit("empty_payload"))
        .when(
            F.col("parsed_event").isNull() | F.col("_corrupt_record").isNotNull(),
            F.lit("deserialization_error"),
        )
        .when(joined == "", F.lit(None).cast("string"))
        .otherwise(joined)
    )


def bronze_cdc_error_reason() -> Column:
    """Classify non-tombstone Debezium CDC rows while accepting UPDATE before=null."""
    op = F.col("op")
    checks = [
        F.when(op.isNull() | (~op.isin(*ALLOWED_CDC_OPS)), F.lit("invalid_cdc_op")),
        F.when(F.col("product_id").isNull() | (F.col("product_id") <= 0), F.lit("missing_or_invalid_product_id")),
        F.when(op.isin("c", "u", "r") & F.col("after").isNull(), F.lit("missing_after_for_upsert")),
    ]
    joined = F.concat_ws(";", *checks)
    return (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("deserialization_error"))
        .when(F.col("payload_json").isNull(), F.lit("missing_payload_envelope"))
        .when(joined == "", F.lit(None).cast("string"))
        .otherwise(joined)
    )
