"""Modular REES46 -> Apache Kafka producer package (Ticket B1)."""

from streaming.producer.config import ProducerConfig
from streaming.producer.metrics import ProducerMetrics
from streaming.producer.runner import REES46StreamProducer
from streaming.producer.serializer import (
    REES46_FIELDS,
    SerializedEvent,
    serialize_rees46_row,
)

__all__ = [
    "ProducerConfig",
    "ProducerMetrics",
    "REES46StreamProducer",
    "REES46_FIELDS",
    "SerializedEvent",
    "serialize_rees46_row",
]
