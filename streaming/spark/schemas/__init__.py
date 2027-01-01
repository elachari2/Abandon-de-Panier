"""Schema definitions for REES46 events and Debezium CDC envelopes (Ticket B3)."""

from streaming.spark.schemas.debezium_schema import (
    DEBEZIUM_KEY_SCHEMA,
    DEBEZIUM_PRODUCTS_ENVELOPE_SCHEMA,
    DEBEZIUM_PRODUCT_ROW_SCHEMA,
    DEBEZIUM_SOURCE_SCHEMA,
)
from streaming.spark.schemas.rees46_schema import (
    ALLOWED_EVENT_TYPES,
    REES46_EVENT_SCHEMA,
    REES46_FIELD_NAMES,
)

__all__ = [
    "ALLOWED_EVENT_TYPES",
    "REES46_EVENT_SCHEMA",
    "REES46_FIELD_NAMES",
    "DEBEZIUM_KEY_SCHEMA",
    "DEBEZIUM_PRODUCT_ROW_SCHEMA",
    "DEBEZIUM_SOURCE_SCHEMA",
    "DEBEZIUM_PRODUCTS_ENVELOPE_SCHEMA",
]
