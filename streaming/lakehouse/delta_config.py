"""Centralized configuration for Delta Lake 3.3.1 Bronze Lakehouse (Ticket B4).

All Delta paths and streaming checkpoints live under `lakehouse_root` (mounted on the
dedicated persistent Docker volume `lakehouse_delta_data:/opt/lakehouse`) so B3
checkpoints under `checkpoints/spark/` remain completely untouched.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from streaming.spark.config import SparkStreamingConfig

try:
    from dotenv import load_dotenv
except ImportError:
    def load_dotenv(*_args: object, **_kwargs: object) -> bool:
        return False

DEFAULT_LAKEHOUSE_ROOT = "/opt/lakehouse"
DEFAULT_DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.3.1"
DEFAULT_DELTA_JARS_DIR = "/opt/spark-delta-jars"
DEFAULT_KAFKA_JARS_DIR = "/opt/spark-kafka-jars"
DEFAULT_BRONZE_EVENTS_TABLE = "bronze_events"
DEFAULT_BRONZE_PRODUCTS_CDC_TABLE = "bronze_products_cdc"
DEFAULT_SCHEMA_EVOLUTION_POLICY = "strict"


@dataclass(frozen=True)
class DeltaLakeConfig:
    """Non-sensitive configuration for Delta Lake Bronze tables and streaming ingestion."""

    spark_master: str = "local[2]"
    app_name: str = "panier-abandon-b4-bronze-lakehouse"
    bootstrap_servers: str = "kafka:9092"
    raw_topic: str = "ecommerce.raw.events"
    cdc_topic: str = "cdc.public.products"
    dlq_topic: str = "ecommerce.dlq.events"
    starting_offsets: str = "earliest"
    trigger_interval: str = "5 seconds"
    max_offsets_per_trigger: int = 1000
    shuffle_partitions: int = 4
    lakehouse_root: Path = Path(DEFAULT_LAKEHOUSE_ROOT)
    bronze_events_table: str = DEFAULT_BRONZE_EVENTS_TABLE
    bronze_products_cdc_table: str = DEFAULT_BRONZE_PRODUCTS_CDC_TABLE
    schema_evolution_policy: str = DEFAULT_SCHEMA_EVOLUTION_POLICY
    kafka_jars_dir: Path | None = Path(DEFAULT_KAFKA_JARS_DIR)
    delta_jars_dir: Path | None = Path(DEFAULT_DELTA_JARS_DIR)
    delta_package: str = DEFAULT_DELTA_PACKAGE
    kafka_package: str = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    log_level: str = "WARN"

    def __post_init__(self) -> None:
        if self.schema_evolution_policy not in {"strict", "merge"}:
            raise ValueError(
                f"Invalid DELTA_SCHEMA_EVOLUTION_POLICY '{self.schema_evolution_policy}'. "
                "Expected 'strict' or 'merge'."
            )
        if not self.bronze_events_table.strip() or not self.bronze_products_cdc_table.strip():
            raise ValueError("Bronze table names must not be empty.")
        if self.bronze_events_table == self.bronze_products_cdc_table:
            raise ValueError("Bronze table names must be distinct.")
        if self.max_offsets_per_trigger <= 0:
            raise ValueError("SPARK_MAX_OFFSETS_PER_TRIGGER must be > 0.")

    @property
    def bronze_events_path(self) -> Path:
        return self.lakehouse_root / "bronze" / "events"

    @property
    def bronze_products_cdc_path(self) -> Path:
        return self.lakehouse_root / "bronze" / "products_cdc"

    @property
    def checkpoint_events_dir(self) -> Path:
        return self.lakehouse_root / "checkpoints" / "bronze_events"

    @property
    def checkpoint_cdc_dir(self) -> Path:
        return self.lakehouse_root / "checkpoints" / "bronze_products_cdc"

    @property
    def warehouse_dir(self) -> Path:
        return self.lakehouse_root / "warehouse"

    @property
    def metastore_dir(self) -> Path:
        return self.lakehouse_root / "metastore_db"

    @property
    def merge_schema(self) -> bool:
        return self.schema_evolution_policy == "merge"

    def to_spark_streaming_config(self) -> SparkStreamingConfig:
        """Bridge to the existing B3 Kafka reader config (no duplication)."""
        return SparkStreamingConfig(
            spark_master=self.spark_master,
            app_name=self.app_name,
            bootstrap_servers=self.bootstrap_servers,
            raw_topic=self.raw_topic,
            cdc_topic=self.cdc_topic,
            dlq_topic=self.dlq_topic,
            starting_offsets=self.starting_offsets,
            trigger_interval=self.trigger_interval,
            max_offsets_per_trigger=self.max_offsets_per_trigger,
            checkpoint_base_dir=self.lakehouse_root / "checkpoints",
            shuffle_partitions=self.shuffle_partitions,
            kafka_jars_dir=self.kafka_jars_dir,
            kafka_package=self.kafka_package,
            log_level=self.log_level,
        )

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> DeltaLakeConfig:
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=False)
        else:
            load_dotenv(override=False)

        return cls(
            spark_master=os.getenv("SPARK_MASTER", "local[2]"),
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            raw_topic=os.getenv("KAFKA_RAW_TOPIC", "ecommerce.raw.events"),
            cdc_topic=os.getenv("KAFKA_CDC_TOPIC", "cdc.public.products"),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "ecommerce.dlq.events"),
            starting_offsets=os.getenv("SPARK_STARTING_OFFSETS", "earliest"),
            trigger_interval=os.getenv("SPARK_TRIGGER_INTERVAL", "5 seconds"),
            max_offsets_per_trigger=int(os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", "1000")),
            shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")),
            lakehouse_root=Path(os.getenv("LAKEHOUSE_ROOT", DEFAULT_LAKEHOUSE_ROOT)),
            bronze_events_table=os.getenv("DELTA_BRONZE_EVENTS_TABLE", DEFAULT_BRONZE_EVENTS_TABLE),
            bronze_products_cdc_table=os.getenv(
                "DELTA_BRONZE_PRODUCTS_CDC_TABLE", DEFAULT_BRONZE_PRODUCTS_CDC_TABLE
            ),
            schema_evolution_policy=os.getenv(
                "DELTA_SCHEMA_EVOLUTION_POLICY", DEFAULT_SCHEMA_EVOLUTION_POLICY
            ).lower(),
            kafka_jars_dir=Path(os.getenv("SPARK_KAFKA_JARS_DIR", DEFAULT_KAFKA_JARS_DIR)),
            delta_jars_dir=Path(os.getenv("SPARK_DELTA_JARS_DIR", DEFAULT_DELTA_JARS_DIR)),
            log_level=os.getenv("SPARK_LOG_LEVEL", "WARN").upper(),
        )

    def to_safe_dict(self) -> dict[str, object]:
        return {
            "spark_master": self.spark_master,
            "bootstrap_servers": self.bootstrap_servers,
            "raw_topic": self.raw_topic,
            "cdc_topic": self.cdc_topic,
            "lakehouse_root": str(self.lakehouse_root),
            "bronze_events_table": self.bronze_events_table,
            "bronze_events_path": str(self.bronze_events_path),
            "bronze_products_cdc_table": self.bronze_products_cdc_table,
            "bronze_products_cdc_path": str(self.bronze_products_cdc_path),
            "checkpoint_events_dir": str(self.checkpoint_events_dir),
            "checkpoint_cdc_dir": str(self.checkpoint_cdc_dir),
            "schema_evolution_policy": self.schema_evolution_policy,
            "max_offsets_per_trigger": self.max_offsets_per_trigger,
            "trigger_interval": self.trigger_interval,
        }
