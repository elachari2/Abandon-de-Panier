"""Reusable PySpark validation expressions for REES46 events and Debezium CDC (B3)."""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

from streaming.spark.schemas.debezium_schema import ALLOWED_CDC_OPS
from streaming.spark.schemas.rees46_schema import ALLOWED_EVENT_TYPES

STATUS_VALID = "VALID"
STATUS_INVALID = "INVALID"
STATUS_TOMBSTONE = "TOMBSTONE"


def build_rees46_error_reason() -> Column:
    """Return a semicolon-joined error reason string (or NULL when event is valid).

    Expects columns: `raw_value`, `parsed_event`, `event_ts`, `event_type`,
    `product_id`, `price`, `user_id`, `user_session`.
    """
    checks = [
        F.when(F.col("raw_value").isNull() | (F.trim(F.col("raw_value")) == ""), F.lit("empty_payload")),
        F.when(
            F.col("raw_value").isNotNull()
            & (F.col("parsed_event").isNull() | F.col("_corrupt_record").isNotNull()),
            F.lit("deserialization_error"),
        ),
        F.when(F.col("event_ts").isNull(), F.lit("invalid_or_missing_event_time")),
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
        F.when(
            F.col("user_session").isNull() | (F.trim(F.col("user_session")) == ""),
            F.lit("missing_user_session"),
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


def build_cdc_error_reason() -> Column:
    """Return an error reason string for non-tombstone Debezium CDC records (NULL if valid).

    Important B2 rule: `UPDATE` with `before=null` is VALID under `REPLICA IDENTITY DEFAULT`.
    """
    op = F.col("cdc_op")
    is_upsert_or_read = op.isin("c", "u", "r")
    is_delete = op == F.lit("d")

    checks = [
        F.when(F.col("envelope").isNull() | F.col("envelope.payload").isNull(), F.lit("missing_payload_envelope")),
        F.when(op.isNull() | (~op.isin(*ALLOWED_CDC_OPS)), F.lit("invalid_cdc_op")),
        F.when(F.col("cdc_product_id").isNull() | (F.col("cdc_product_id") <= 0), F.lit("missing_or_invalid_product_id")),
        F.when(is_upsert_or_read & F.col("after").isNull(), F.lit("missing_after_for_upsert")),
        F.when(is_delete & F.col("before").isNull() & F.col("key_product_id").isNull(), F.lit("missing_key_for_delete")),
        F.when(
            F.col("source_table").isNull() | (F.col("source_table") != F.lit("products")),
            F.lit("unexpected_source_table"),
        ),
    ]
    joined = F.concat_ws(";", *checks)
    return F.when(joined == "", F.lit(None).cast("string")).otherwise(joined)
