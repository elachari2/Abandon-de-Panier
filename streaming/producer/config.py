"""Externalized configuration for the REES46 Kafka producer (Ticket B1)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

DEFAULT_TOPIC = "ecommerce.raw.events"
DEFAULT_CHUNK_SIZE = 10_000
DEFAULT_BATCH_SIZE = 65_536
DEFAULT_COMPRESSION_TYPE = "snappy"
DEFAULT_ACKS = "all"
DEFAULT_RETRIES = 5
DEFAULT_LINGER_MS = 20
DEFAULT_DELIVERY_TIMEOUT_MS = 30_000
DEFAULT_LOG_LEVEL = "INFO"
DEFAULT_REJECT_FILE = Path("streaming/producer/rejected_events.jsonl")

VALID_COMPRESSION_TYPES = frozenset({"none", "gzip", "snappy", "lz4", "zstd"})
VALID_ACKS_VALUES = frozenset({"0", "1", "all", "-1"})


def _parse_positive_int(raw: str, name: str) -> int:
    value = int(raw)
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {value}")
    return value


def _parse_non_negative_int(raw: str, name: str) -> int:
    value = int(raw)
    if value < 0:
        raise ValueError(f"{name} must be a non-negative integer, got {value}")
    return value


@dataclass(frozen=True)
class ProducerConfig:
    """Configuration loaded from environment variables with safe defaults."""

    bootstrap_servers: str = "localhost:19092"
    topic: str = DEFAULT_TOPIC
    chunk_size: int = DEFAULT_CHUNK_SIZE
    batch_size: int = DEFAULT_BATCH_SIZE
    compression_type: str = DEFAULT_COMPRESSION_TYPE
    acks: str = DEFAULT_ACKS
    retries: int = DEFAULT_RETRIES
    linger_ms: int = DEFAULT_LINGER_MS
    delivery_timeout_ms: int = DEFAULT_DELIVERY_TIMEOUT_MS
    log_level: str = DEFAULT_LOG_LEVEL
    reject_file: Path = DEFAULT_REJECT_FILE
    client_id: str = "panier-abandon-rees46-producer"
    enable_idempotence: bool = True

    def __post_init__(self) -> None:
        if not self.bootstrap_servers.strip():
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS must not be empty.")
        if not self.topic.strip():
            raise ValueError("KAFKA_TOPIC must not be empty.")
        if self.chunk_size <= 0:
            raise ValueError(f"KAFKA_CHUNK_SIZE must be > 0, got {self.chunk_size}")
        if self.batch_size <= 0:
            raise ValueError(f"KAFKA_BATCH_SIZE must be > 0, got {self.batch_size}")
        if self.compression_type not in VALID_COMPRESSION_TYPES:
            raise ValueError(
                f"Invalid KAFKA_COMPRESSION_TYPE '{self.compression_type}'. "
                f"Expected one of {sorted(VALID_COMPRESSION_TYPES)}."
            )
        if str(self.acks) not in VALID_ACKS_VALUES:
            raise ValueError(
                f"Invalid KAFKA_ACKS '{self.acks}'. Expected one of {sorted(VALID_ACKS_VALUES)}."
            )
        if self.retries < 0:
            raise ValueError(f"KAFKA_RETRIES must be >= 0, got {self.retries}")
        if self.linger_ms < 0:
            raise ValueError(f"KAFKA_LINGER_MS must be >= 0, got {self.linger_ms}")
        if self.delivery_timeout_ms <= 0:
            raise ValueError(
                f"KAFKA_DELIVERY_TIMEOUT_MS must be > 0, got {self.delivery_timeout_ms}"
            )

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> ProducerConfig:
        """Build ProducerConfig from environment variables (optionally loading .env)."""
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=False)
        else:
            load_dotenv(override=False)

        kafka_port = os.getenv("KAFKA_EXTERNAL_PORT", "19092")
        bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS") or f"localhost:{kafka_port}"
        topic = os.getenv("KAFKA_TOPIC") or os.getenv("KAFKA_RAW_TOPIC") or DEFAULT_TOPIC
        chunk_size = _parse_positive_int(
            os.getenv("KAFKA_CHUNK_SIZE", str(DEFAULT_CHUNK_SIZE)), "KAFKA_CHUNK_SIZE"
        )
        batch_size = _parse_positive_int(
            os.getenv("KAFKA_BATCH_SIZE", str(DEFAULT_BATCH_SIZE)), "KAFKA_BATCH_SIZE"
        )
        compression_type = os.getenv("KAFKA_COMPRESSION_TYPE", DEFAULT_COMPRESSION_TYPE).lower()
        acks = os.getenv("KAFKA_ACKS", DEFAULT_ACKS).lower()
        retries = _parse_non_negative_int(
            os.getenv("KAFKA_RETRIES", str(DEFAULT_RETRIES)), "KAFKA_RETRIES"
        )
        linger_ms = _parse_non_negative_int(
            os.getenv("KAFKA_LINGER_MS", str(DEFAULT_LINGER_MS)), "KAFKA_LINGER_MS"
        )
        delivery_timeout_ms = _parse_positive_int(
            os.getenv("KAFKA_DELIVERY_TIMEOUT_MS", str(DEFAULT_DELIVERY_TIMEOUT_MS)),
            "KAFKA_DELIVERY_TIMEOUT_MS",
        )
        log_level = os.getenv("PRODUCER_LOG_LEVEL", DEFAULT_LOG_LEVEL).upper()
        reject_file = Path(os.getenv("PRODUCER_REJECT_FILE", str(DEFAULT_REJECT_FILE)))

        # Idempotence requires acks=all and retries>0
        enable_idempotence = acks in {"all", "-1"} and retries > 0

        return cls(
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            chunk_size=chunk_size,
            batch_size=batch_size,
            compression_type=compression_type,
            acks=acks,
            retries=retries,
            linger_ms=linger_ms,
            delivery_timeout_ms=delivery_timeout_ms,
            log_level=log_level,
            reject_file=reject_file,
            enable_idempotence=enable_idempotence,
        )

    def to_confluent_config(self) -> dict[str, object]:
        """Return a config dictionary ready for `confluent_kafka.Producer`."""
        cfg: dict[str, object] = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "acks": self.acks,
            "retries": self.retries,
            "compression.type": self.compression_type,
            "batch.size": self.batch_size,
            "linger.ms": self.linger_ms,
            "delivery.timeout.ms": self.delivery_timeout_ms,
            "enable.idempotence": self.enable_idempotence,
        }
        return cfg

    def to_safe_dict(self) -> dict[str, object]:
        """Return a loggable dictionary of non-sensitive configuration fields."""
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "topic": self.topic,
            "chunk_size": self.chunk_size,
            "batch_size": self.batch_size,
            "compression_type": self.compression_type,
            "acks": self.acks,
            "retries": self.retries,
            "linger_ms": self.linger_ms,
            "delivery_timeout_ms": self.delivery_timeout_ms,
            "log_level": self.log_level,
            "reject_file": str(self.reject_file),
            "enable_idempotence": self.enable_idempotence,
        }
