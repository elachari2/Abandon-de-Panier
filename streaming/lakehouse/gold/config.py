"""Centralized configuration for Delta Lake Gold layer (Ticket B6).

All Gold Delta tables and quality reports live under `lakehouse_root`
(`/opt/lakehouse` on persistent Docker volume `lakehouse_delta_data`),
strictly isolated from Bronze (B4), Silver (B5), and all B3/B4/B5 checkpoints.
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

# Validated Ticket A2 / A3 constants (never altered in B6)
GOLD_HORIZON_SECONDS: int = 7_200
GOLD_TRAIN_END_UTC: str = "2019-10-21 00:00:00"
GOLD_VAL_END_UTC: str = "2019-10-26 00:00:00"
GOLD_TEST_END_UTC: str = "2019-10-31 00:00:00"

# Exact 9 causal features retained by Ticket A3 (excluding constant cart_count & unique_products_added)
GOLD_BASE_MODEL_FEATURES: tuple[str, ...] = (
    "view_count",
    "unique_products_viewed",
    "session_duration",
    "average_view_price",
    "total_cart_value",
    "session_start_hour",
    "session_day_of_week",
    "has_pre_cart_view",
    "has_zero_price_cart",
)


@dataclass(frozen=True)
class GoldConfig:
    """Non-sensitive configuration for Gold Delta tables, ML horizon, and splits."""

    lakehouse_root: Path = Path("/opt/lakehouse")
    spark_master: str = "local[2]"
    app_name: str = "panier-abandon-b6-gold"
    shuffle_partitions: int = 4
    delta_jars_dir: Path | None = Path("/opt/spark-delta-jars")
    kafka_jars_dir: Path | None = Path("/opt/spark-kafka-jars")
    horizon_seconds: int = GOLD_HORIZON_SECONDS
    train_end_utc: str = GOLD_TRAIN_END_UTC
    validation_end_utc: str = GOLD_VAL_END_UTC
    test_end_utc: str = GOLD_TEST_END_UTC
    exclude_multi_user_sessions: bool = True
    exclude_right_censored_negatives: bool = True
    impute_missing_view_price: bool = True
    late_event_lookback_hours: int = 24
    log_level: str = "WARN"

    def __post_init__(self) -> None:
        if self.horizon_seconds <= 0:
            raise ValueError("GOLD_HORIZON_SECONDS must be > 0.")
        if self.late_event_lookback_hours < 0:
            raise ValueError("late_event_lookback_hours must be >= 0.")
        if not (self.train_end_utc < self.validation_end_utc < self.test_end_utc):
            raise ValueError("Chronological split boundaries must satisfy train < validation < test.")

    # Read-only Silver inputs
    @property
    def silver_events_path(self) -> Path:
        return self.lakehouse_root / "silver" / "events"

    @property
    def silver_products_path(self) -> Path:
        return self.lakehouse_root / "silver" / "products"

    @property
    def silver_sessions_path(self) -> Path:
        return self.lakehouse_root / "silver" / "sessions"

    # Gold Delta outputs
    @property
    def gold_funnel_cube_path(self) -> Path:
        return self.lakehouse_root / "gold" / "funnel_cube"

    @property
    def gold_session_features_path(self) -> Path:
        return self.lakehouse_root / "gold" / "session_features"

    @property
    def gold_kpi_hourly_path(self) -> Path:
        return self.lakehouse_root / "gold" / "kpi_hourly"

    @property
    def quality_reports_dir(self) -> Path:
        return self.lakehouse_root / "gold" / "quality_reports"

    # Dedicated Gold checkpoints (isolated from B3, B4, B5)
    @property
    def checkpoint_funnel_cube_dir(self) -> Path:
        return self.lakehouse_root / "checkpoints" / "gold_funnel_cube"

    @property
    def checkpoint_session_features_dir(self) -> Path:
        return self.lakehouse_root / "checkpoints" / "gold_session_features"

    @property
    def checkpoint_kpi_hourly_dir(self) -> Path:
        return self.lakehouse_root / "checkpoints" / "gold_kpi_hourly"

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
    def from_env(cls, env_file: Path | None = None) -> GoldConfig:
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=False)
        else:
            load_dotenv(override=False)

        return cls(
            lakehouse_root=Path(os.getenv("LAKEHOUSE_ROOT", "/opt/lakehouse")),
            spark_master=os.getenv("SPARK_MASTER", "local[2]"),
            shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")),
            delta_jars_dir=Path(os.getenv("SPARK_DELTA_JARS_DIR", "/opt/spark-delta-jars")),
            kafka_jars_dir=Path(os.getenv("SPARK_KAFKA_JARS_DIR", "/opt/spark-kafka-jars")),
            horizon_seconds=int(os.getenv("GOLD_HORIZON_SECONDS", str(GOLD_HORIZON_SECONDS))),
            train_end_utc=os.getenv("GOLD_TRAIN_END_UTC", GOLD_TRAIN_END_UTC),
            validation_end_utc=os.getenv("GOLD_VAL_END_UTC", GOLD_VAL_END_UTC),
            test_end_utc=os.getenv("GOLD_TEST_END_UTC", GOLD_TEST_END_UTC),
            log_level=os.getenv("SPARK_LOG_LEVEL", "WARN").upper(),
        )

    def to_safe_dict(self) -> dict[str, object]:
        """Loggable config dictionary (never contains secrets)."""
        return {
            "lakehouse_root": str(self.lakehouse_root),
            "gold_funnel_cube_path": str(self.gold_funnel_cube_path),
            "gold_session_features_path": str(self.gold_session_features_path),
            "gold_kpi_hourly_path": str(self.gold_kpi_hourly_path),
            "quality_reports_dir": str(self.quality_reports_dir),
            "horizon_seconds": self.horizon_seconds,
            "train_end_utc": self.train_end_utc,
            "validation_end_utc": self.validation_end_utc,
            "test_end_utc": self.test_end_utc,
            "exclude_multi_user_sessions": self.exclude_multi_user_sessions,
            "exclude_right_censored_negatives": self.exclude_right_censored_negatives,
        }
