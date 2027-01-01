"""Execution metrics and coherence reporting for the REES46 producer (Ticket B1)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class ProducerMetrics:
    """Tracks exact ingestion counters; published_messages increments only on Kafka ack."""

    topic: str
    chunk_size: int
    mode: str
    dry_run: bool = False
    rows_read: int = 0
    valid_messages: int = 0
    published_messages: int = 0
    rejected_messages: int = 0
    kafka_errors: int = 0
    missing_session_keys: int = 0
    chunks_processed: int = 0
    duration_seconds: float = 0.0
    stopped_early: bool = False

    @property
    def throughput_msg_per_sec(self) -> float:
        if self.duration_seconds <= 0.0:
            return 0.0
        return round(self.published_messages / self.duration_seconds, 2)

    @property
    def counters_coherent(self) -> bool:
        """Check accounting invariants: read = valid + rejected, valid = published + kafka_errors."""
        return (
            self.rows_read == (self.valid_messages + self.rejected_messages)
            and self.valid_messages == (self.published_messages + self.kafka_errors)
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "topic": self.topic,
            "mode": self.mode,
            "dry_run": self.dry_run,
            "chunk_size": self.chunk_size,
            "chunks_processed": self.chunks_processed,
            "rows_read": self.rows_read,
            "valid_messages": self.valid_messages,
            "published_messages": self.published_messages,
            "rejected_messages": self.rejected_messages,
            "kafka_errors": self.kafka_errors,
            "missing_session_keys": self.missing_session_keys,
            "duration_seconds": round(self.duration_seconds, 3),
            "throughput_msg_per_sec": self.throughput_msg_per_sec,
            "stopped_early": self.stopped_early,
            "counters_coherent": self.counters_coherent,
        }
