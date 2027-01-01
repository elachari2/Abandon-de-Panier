"""Kafka client wrapper with connectivity checks, backpressure, and ack accounting (B1)."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from streaming.producer.config import ProducerConfig

DeliveryCallback = Callable[[bool, str | None], None]


class KafkaConnectionError(RuntimeError):
    """Raised when the Kafka broker cannot be reached or topic metadata fails."""


class KafkaProducerClient:
    """Thin wrapper over `confluent_kafka.Producer` with safe delivery tracking."""

    def __init__(self, config: ProducerConfig, logger: logging.Logger | None = None) -> None:
        self.config = config
        self.logger = logger or logging.getLogger("streaming.producer.kafka_client")
        self._producer: Any = None
        self._in_flight: int = 0
        self.backend: str = "confluent_kafka"

    def connect(self, timeout_sec: float = 5.0) -> list[str]:
        """Instantiate the producer and verify broker reachability + topic existence."""
        try:
            from confluent_kafka import KafkaException, Producer
        except ImportError as exc:
            raise KafkaConnectionError(
                f"confluent_kafka is unavailable in this environment: {exc}"
            ) from exc

        try:
            producer = Producer(self.config.to_confluent_config())
            metadata = producer.list_topics(timeout=timeout_sec)
        except KafkaException as exc:
            raise KafkaConnectionError(
                f"Failed to connect to Kafka broker '{self.config.bootstrap_servers}': {exc}"
            ) from exc
        except Exception as exc:
            raise KafkaConnectionError(
                f"Unexpected error connecting to Kafka '{self.config.bootstrap_servers}': {exc}"
            ) from exc

        topics = sorted(metadata.topics.keys())
        if self.config.topic not in metadata.topics:
            self.logger.warning(
                "Target topic '%s' not found in broker metadata (available=%s). "
                "Auto-create may be disabled on the broker.",
                self.config.topic,
                topics,
            )

        self._producer = producer
        return topics

    def publish(
        self,
        key: str | None,
        payload: str,
        on_result: DeliveryCallback,
    ) -> None:
        """Queue one JSON message with backpressure handling; ack reported via `on_result`."""
        if self._producer is None:
            raise KafkaConnectionError("KafkaProducerClient is not connected.")

        encoded_key = key.encode("utf-8") if key is not None else None
        encoded_value = payload.encode("utf-8")

        def _delivery_cb(err: Any, _msg: Any) -> None:
            self._in_flight = max(0, self._in_flight - 1)
            if err is not None:
                self.logger.error("Kafka delivery failed: %s", err)
                on_result(False, str(err))
            else:
                on_result(True, None)

        self._in_flight += 1
        while True:
            try:
                self._producer.produce(
                    topic=self.config.topic,
                    key=encoded_key,
                    value=encoded_value,
                    on_delivery=_delivery_cb,
                )
                break
            except BufferError:
                self._producer.poll(0.1)
            except Exception as exc:
                self._in_flight = max(0, self._in_flight - 1)
                self.logger.error("Kafka produce error: %s", exc)
                on_result(False, str(exc))
                return

        self._producer.poll(0)

    def flush(self, timeout_sec: float = 30.0) -> int:
        """Wait for all pending deliveries; return count of still-undelivered messages."""
        if self._producer is None:
            return 0
        return int(self._producer.flush(timeout=timeout_sec))

    def close(self) -> None:
        """Flush remaining messages and release underlying handle."""
        if self._producer is not None:
            self._producer.flush(timeout=30.0)
            self._producer = None
