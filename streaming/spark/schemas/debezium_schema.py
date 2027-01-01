"""Real Debezium PostgreSQL CDC `{schema, payload}` envelope schema (Ticket B2/B3).

Matches the exact JSON emitted by `postgres-products-cdc` on `cdc.public.products`.
`REPLICA IDENTITY DEFAULT`: `before` may be null on UPDATE and contain PK + defaults on DELETE.
"""

from __future__ import annotations

from pyspark.sql.types import LongType, DoubleType, StringType, StructField, StructType

ALLOWED_CDC_OPS: tuple[str, ...] = ("c", "u", "d", "r")

DEBEZIUM_KEY_SCHEMA = StructType(
    [
        StructField(
            "payload",
            StructType([StructField("product_id", LongType(), True)]),
            True,
        )
    ]
)

DEBEZIUM_PRODUCT_ROW_SCHEMA = StructType(
    [
        StructField("product_id", LongType(), True),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True),
    ]
)

DEBEZIUM_SOURCE_SCHEMA = StructType(
    [
        StructField("version", StringType(), True),
        StructField("connector", StringType(), True),
        StructField("name", StringType(), True),
        StructField("ts_ms", LongType(), True),
        StructField("snapshot", StringType(), True),
        StructField("db", StringType(), True),
        StructField("sequence", StringType(), True),
        StructField("schema", StringType(), True),
        StructField("table", StringType(), True),
        StructField("txId", LongType(), True),
        StructField("lsn", LongType(), True),
    ]
)

DEBEZIUM_PAYLOAD_SCHEMA = StructType(
    [
        StructField("before", DEBEZIUM_PRODUCT_ROW_SCHEMA, True),
        StructField("after", DEBEZIUM_PRODUCT_ROW_SCHEMA, True),
        StructField("source", DEBEZIUM_SOURCE_SCHEMA, True),
        StructField("op", StringType(), True),
        StructField("ts_ms", LongType(), True),
        StructField("ts_us", LongType(), True),
        StructField("ts_ns", LongType(), True),
    ]
)

# Real Kafka Connect JsonConverter envelope (`{schema, payload}`).
DEBEZIUM_PRODUCTS_ENVELOPE_SCHEMA = StructType(
    [
        StructField("payload", DEBEZIUM_PAYLOAD_SCHEMA, True),
    ]
)
