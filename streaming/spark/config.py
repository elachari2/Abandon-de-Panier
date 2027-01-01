"""Externalized configuration for Spark Structured Streaming (Ticket B3)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:  # Official apache/spark image does not bundle python-dotenv
    def load_dotenv(*_args: object, **_kwargs: object) -> bool:
        return False

DEFAULT_SPARK_MASTER = "local[2]"
DEFAULT_BOOTSTRAP_SERVERS = "localhost:19092"
DEFAULT_RAW_TOPIC = "ecommerce.raw.events"
DEFAULT_CDC_TOPIC = "cdc.public.products"
DEFAULT_DLQ_TOPIC = "ecommerce.dlq.events"
DEFAULT_STARTING_OFFSETS = "earliest"
DEFAULT_TRIGGER_INTERVAL = "5 seconds"
DEFAULT_MAX_OFFSETS_PER_TRIGGER = 1000
DEFAULT_CHECKPOINT_BASE_DIR = "checkpoints/spark"
DEFAULT_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
DEFAULT_SHUFFLE_PARTITIONS = 4


@dataclass(frozen=True)
class SparkStreamingConfig:
    """Centralized, non-sensitive configuration for both Kafka streams."""

    spark_master: str = DEFAULT_SPARK_MASTER
    app_name: str = "panier-abandon-b3-streaming"
    bootstrap_servers: str = DEFAULT_BOOTSTRAP_SERVERS
    raw_topic: str = DEFAULT_RAW_TOPIC
    cdc_topic: str = DEFAULT_CDC_TOPIC
    dlq_topic: str = DEFAULT_DLQ_TOPIC
    starting_offsets: str = DEFAULT_STARTING_OFFSETS
    trigger_interval: str = DEFAULT_TRIGGER_INTERVAL
    max_offsets_per_trigger: int = DEFAULT_MAX_OFFSETS_PER_TRIGGER
    checkpoint_base_dir: Path = Path(DEFAULT_CHECKPOINT_BASE_DIR)
    shuffle_partitions: int = DEFAULT_SHUFFLE_PARTITIONS
    kafka_jars_dir: Path | None = None
    kafka_package: str = DEFAULT_KAFKA_PACKAGE
    fail_on_data_loss: bool = False
    publish_dlq_to_kafka: bool = False
    log_level: str = "WARN"

    def __post_init__(self) -> None:
        if not self.spark_master.strip():
            raise ValueError("SPARK_MASTER must not be empty.")
        if not self.bootstrap_servers.strip():
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS must not be empty.")
        if not self.raw_topic.strip() or not self.cdc_topic.strip():
            raise ValueError("KAFKA_RAW_TOPIC and KAFKA_CDC_TOPIC must not be empty.")
        if self.max_offsets_per_trigger <= 0:
            raise ValueError(
                f"SPARK_MAX_OFFSETS_PER_TRIGGER must be > 0, got {self.max_offsets_per_trigger}"
            )
        if self.shuffle_partitions <= 0:
            raise ValueError("SPARK_SHUFFLE_PARTITIONS must be > 0.")

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> SparkStreamingConfig:
        """Load configuration from environment variables (optionally reading .env)."""
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=False)
        else:
            load_dotenv(override=False)

        kafka_port = os.getenv("KAFKA_EXTERNAL_PORT", "19092")
        bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS") or f"localhost:{kafka_port}"
        jars_env = os.getenv("SPARK_KAFKA_JARS_DIR")
        jars_dir = Path(jars_env) if jars_env else None
        publish_dlq = os.getenv("SPARK_PUBLISH_DLQ_TO_KAFKA", "false").lower() in {
            "1",
            "true",
            "yes",
        }

        return cls(
            spark_master=os.getenv("SPARK_MASTER", DEFAULT_SPARK_MASTER),
            bootstrap_servers=bootstrap,
            raw_topic=os.getenv("KAFKA_RAW_TOPIC", DEFAULT_RAW_TOPIC),
            cdc_topic=os.getenv("KAFKA_CDC_TOPIC", DEFAULT_CDC_TOPIC),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", DEFAULT_DLQ_TOPIC),
            starting_offsets=os.getenv("SPARK_STARTING_OFFSETS", DEFAULT_STARTING_OFFSETS),
            trigger_interval=os.getenv("SPARK_TRIGGER_INTERVAL", DEFAULT_TRIGGER_INTERVAL),
            max_offsets_per_trigger=int(
                os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", str(DEFAULT_MAX_OFFSETS_PER_TRIGGER))
            ),
            checkpoint_base_dir=Path(
                os.getenv("SPARK_CHECKPOINT_BASE_DIR", DEFAULT_CHECKPOINT_BASE_DIR)
            ),
            shuffle_partitions=int(
                os.getenv("SPARK_SHUFFLE_PARTITIONS", str(DEFAULT_SHUFFLE_PARTITIONS))
            ),
            kafka_jars_dir=jars_dir,
            kafka_package=os.getenv("SPARK_KAFKA_PACKAGE", DEFAULT_KAFKA_PACKAGE),
            publish_dlq_to_kafka=publish_dlq,
            log_level=os.getenv("SPARK_LOG_LEVEL", "WARN").upper(),
        )

    def to_safe_dict(self) -> dict[str, object]:
        """Non-sensitive representation suitable for structured logs."""
        return {
            "spark_master": self.spark_master,
            "app_name": self.app_name,
            "bootstrap_servers": self.bootstrap_servers,
            "raw_topic": self.raw_topic,
            "cdc_topic": self.cdc_topic,
            "dlq_topic": self.dlq_topic,
            "starting_offsets": self.starting_offsets,
            "trigger_interval": self.trigger_interval,
            "max_offsets_per_trigger": self.max_offsets_per_trigger,
            "checkpoint_base_dir": str(self.checkpoint_base_dir),
            "shuffle_partitions": self.shuffle_partitions,
            "publish_dlq_to_kafka": self.publish_dlq_to_kafka,
        }
