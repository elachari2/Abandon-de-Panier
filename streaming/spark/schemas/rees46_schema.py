"""Exact 9-column REES46 event schema matching Ticket B1 (`ecommerce.raw.events`)."""

from __future__ import annotations

from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

REES46_FIELD_NAMES: tuple[str, ...] = (
    "event_time",
    "event_type",
    "product_id",
    "category_id",
    "category_code",
    "brand",
    "price",
    "user_id",
    "user_session",
)

# Real event types present in REES46 2019-Oct.csv (no simulated remove_from_cart).
ALLOWED_EVENT_TYPES: tuple[str, ...] = ("view", "cart", "purchase")

# Strict 9-column schema. Older B1 messages containing schema_version/ingested_at/source_file
# remain readable because Spark `from_json` ignores extra JSON fields safely.
REES46_EVENT_SCHEMA = StructType(
    [
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", LongType(), True),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("user_id", LongType(), True),
        StructField("user_session", StringType(), True),
    ]
)
