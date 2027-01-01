"""Centralized configuration for Delta Lake Silver layer (Ticket B5).

All paths sit under `lakehouse_root` (`/opt/lakehouse` on persistent Docker volume
`lakehouse_delta_data`), strictly isolated from B3 (`checkpoints/spark/`) and B4
(`/opt/lakehouse/bronze/` and `/opt/lakehouse/checkpoints/bronze_*`).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from streaming.lakehouse.delta_config import DeltaLakeConfig

try:
    from dotenv import load_dotenv
except ImportError:
    def load_dotenv(*_args: object, **_kwargs: object) -> bool:
        return False

DEFAULT_MAX_PRICE = 10_000.0
DEFAULT_INACTIVITY_TIMEOUT_SECONDS = 1800  # 30 min (covers 99.28% of cart->purchase delays in A1-A3)
DEFAULT_WATERMARK_DELAY = "10 minutes"
DEFAULT_DATASET_START_DATE = "2019-10-01"
DEFAULT_DATASET_END_DATE = "2019-11-01"
ALLOWED_SILVER_EVENT_TYPES: tuple[str, ...] = ("view", "cart", "purchase")


@dataclass(frozen=True)
class SilverConfig:
    """Non-sensitive configuration for Silver Delta tables, quality, and sessionization."""

    lakehouse_root: Path = Path("/opt/lakehouse")
    spark_master: str = "local[2]"
    app_name: str = "panier-abandon-b5-silver"
    shuffle_partitions: int = 4
    delta_jars_dir: Path | None = Path("/opt/spark-delta-jars")
    kafka_jars_dir: Path | None = Path("/opt/spark-kafka-jars")
    min_price_exclusive: float = 0.0
    max_price_inclusive: float = DEFAULT_MAX_PRICE
    inactivity_timeout_seconds: int = DEFAULT_INACTIVITY_TIMEOUT_SECONDS
    watermark_delay: str = DEFAULT_WATERMARK_DELAY
    dataset_start_date: str = DEFAULT_DATASET_START_DATE
    dataset_end_date_exclusive: str = DEFAULT_DATASET_END_DATE
    hmac_env_var: str = "HMAC_SECRET_KEY"
    log_level: str = "WARN"

    def __post_init__(self) -> None:
        if self.min_price_exclusive < 0.0:
            raise ValueError("min_price_exclusive must be >= 0.")
        if self.max_price_inclusive <= self.min_price_exclusive:
            raise ValueError("max_price_inclusive must be greater than min_price_exclusive.")
        if self.inactivity_timeout_seconds <= 0:
            raise ValueError("SILVER_INACTIVITY_TIMEOUT_SECONDS must be > 0.")

    @property
    def bronze_events_path(self) -> Path:
        return self.lakehouse_root / "bronze" / "events"

    @property
    def bronze_products_cdc_path(self) -> Path:
        return self.lakehouse_root / "bronze" / "products_cdc"

    @property
    def silver_events_path(self) -> Path:
        return self.lakehouse_root / "silver" / "events"

    @property
    def silver_products_path(self) -> Path:
        return self.lakehouse_root / "silver" / "products"

    @property
    def silver_sessions_path(self) -> Path:
        return self.lakehouse_root / "silver" / "sessions"

    @property
    def quarantine_events_path(self) -> Path:
        return self.lakehouse_root / "silver" / "quarantine" / "events"

    @property
    def quarantine_products_path(self) -> Path:
        return self.lakehouse_root / "silver" / "quarantine" / "products_cdc"

    @property
    def quality_reports_dir(self) -> Path:
        return self.lakehouse_root / "silver" / "quality_reports"

    @property
    def checkpoint_events_dir(self) -> Path:
        return self.lakehouse_root / "checkpoints" / "silver_events"

    @property
    def checkpoint_products_dir(self) -> Path:
        return self.lakehouse_root / "checkpoints" / "silver_products"

    @property
    def checkpoint_sessions_dir(self) -> Path:
        return self.lakehouse_root / "checkpoints" / "silver_sessions"

    def to_delta_config(self) -> DeltaLakeConfig:
        """Bridge to existing B4 Delta SparkSession builder."""
        return DeltaLakeConfig(
            spark_master=self.spark_master,
            app_name=self.app_name,
            shuffle_partitions=self.shuffle_partitions,
            lakehouse_root=self.lakehouse_root,
            delta_jars_dir=self.delta_jars_dir,
            kafka_jars_dir=self.kafka_jars_dir,
            log_level=self.log_level,
        )

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> SilverConfig:
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=False)
        else:
            load_dotenv(override=False)

        min_price_env = float(os.getenv("SILVER_MIN_PRICE", "0.01"))
        min_excl = max(0.0, min_price_env - 1e-9) if min_price_env > 0 else 0.0
        return cls(
            lakehouse_root=Path(os.getenv("LAKEHOUSE_ROOT", "/opt/lakehouse")),
            spark_master=os.getenv("SPARK_MASTER", "local[2]"),
            shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")),
            delta_jars_dir=Path(os.getenv("SPARK_DELTA_JARS_DIR", "/opt/spark-delta-jars")),
            kafka_jars_dir=Path(os.getenv("SPARK_KAFKA_JARS_DIR", "/opt/spark-kafka-jars")),
            min_price_exclusive=min_excl,
            max_price_inclusive=float(os.getenv("SILVER_MAX_PRICE", str(DEFAULT_MAX_PRICE))),
            inactivity_timeout_seconds=int(
                os.getenv("SILVER_INACTIVITY_TIMEOUT_SECONDS", str(DEFAULT_INACTIVITY_TIMEOUT_SECONDS))
            ),
            watermark_delay=os.getenv("SILVER_WATERMARK_DELAY", DEFAULT_WATERMARK_DELAY),
            dataset_start_date=os.getenv("SILVER_DATASET_START_DATE", DEFAULT_DATASET_START_DATE),
            dataset_end_date_exclusive=os.getenv("SILVER_DATASET_END_DATE", DEFAULT_DATASET_END_DATE),
            log_level=os.getenv("SPARK_LOG_LEVEL", "WARN").upper(),
        )

    def to_safe_dict(self) -> dict[str, object]:
        """Loggable config dictionary (never contains secrets)."""
        return {
            "lakehouse_root": str(self.lakehouse_root),
            "silver_events_path": str(self.silver_events_path),
            "silver_products_path": str(self.silver_products_path),
            "silver_sessions_path": str(self.silver_sessions_path),
            "quarantine_events_path": str(self.quarantine_events_path),
            "quarantine_products_path": str(self.quarantine_products_path),
            "quality_reports_dir": str(self.quality_reports_dir),
            "checkpoint_events_dir": str(self.checkpoint_events_dir),
            "checkpoint_products_dir": str(self.checkpoint_products_dir),
            "checkpoint_sessions_dir": str(self.checkpoint_sessions_dir),
            "max_price_inclusive": self.max_price_inclusive,
            "inactivity_timeout_seconds": self.inactivity_timeout_seconds,
            "watermark_delay": self.watermark_delay,
            "hmac_env_var": self.hmac_env_var,
        }
