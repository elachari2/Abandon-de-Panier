"""Centralized configuration for Apache Spark MLlib pipeline (Ticket B7).

Strictly aligns with validated Ticket A2/A3 causal rules:
- 9 causal features (`ML_FEATURE_COLUMNS`), computed at `t <= t0_first_cart_time`
- Binary target `target_purchased` with horizon `H = 7200s`
- Chronological splits: train / validation / test (excluding `right_censor_margin`)
- Persistent model storage under `/opt/lakehouse/models/spark_mllib` (distinct from Gold)
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from streaming.lakehouse.delta_config import DeltaLakeConfig

try:
    from dotenv import load_dotenv
except ImportError:
    def load_dotenv(*_args: object, **_kwargs: object) -> bool:
        return False

# Exact 9 causal features validated in Ticket A3
ML_FEATURE_COLUMNS: tuple[str, ...] = (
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

# Columns strictly FORBIDDEN as explanatory model features (anti-leakage & A3 audit)
FORBIDDEN_FEATURE_COLUMNS: frozenset[str] = frozenset(
    {
        "cart_count",
        "unique_products_added",
        "target_purchased",
        "label",
        "temporal_split",
        "t0_first_cart_time",
        "t0_date",
        "session_start_time",
        "session_end_time",
        "max_feature_event_time",
        "processing_timestamp",
        "ingestion_timestamp",
        "user_id",
        "user_session",
        "user_id_hash",
        "user_session_hash",
        "session_id_hash",
        "is_multi_user_session",
        "session_quality_status",
        "horizon_seconds",
    }
)

TARGET_COLUMN: str = "target_purchased"
SPLIT_COLUMN: str = "temporal_split"
REQUIRED_SPLITS: tuple[str, ...] = ("train", "validation", "test")
EXCLUDED_SPLIT: str = "right_censor_margin"

A3_HORIZON_SECONDS: int = 7_200
A3_TRAIN_END_UTC: str = "2019-10-21 00:00:00"
A3_VAL_END_UTC: str = "2019-10-26 00:00:00"
A3_TEST_END_UTC: str = "2019-10-31 00:00:00"


@dataclass(frozen=True)
class ModelHyperparams:
    """Controlled, reproducible hyperparameters for the 3 Spark MLlib classifiers."""

    # Logistic Regression (reference linear model)
    lr_max_iter: int = 100
    lr_reg_param: float = 0.01
    lr_elastic_net_param: float = 0.0  # L2 regularization

    # Random Forest Classifier
    rf_num_trees: int = 60
    rf_max_depth: int = 8
    rf_min_instances_per_node: int = 20

    # Gradient-Boosted Trees Classifier
    gbt_max_iter: int = 40
    gbt_max_depth: int = 5
    gbt_step_size: float = 0.1
    gbt_min_instances_per_node: int = 20

    seed: int = 42


@dataclass(frozen=True)
class MLConfig:
    """Central configuration for Spark MLlib training, validation, and model persistence."""

    lakehouse_root: Path = Path("/opt/lakehouse")
    spark_master: str = "local[2]"
    app_name: str = "panier-abandon-b7-spark-mllib"
    shuffle_partitions: int = 4
    delta_jars_dir: Path | None = Path("/opt/spark-delta-jars")
    kafka_jars_dir: Path | None = Path("/opt/spark-kafka-jars")
    analytics_parquet_path: Path = Path("/opt/project/analytics/data/processed/session_features_oct2019.parquet")
    horizon_seconds: int = A3_HORIZON_SECONDS
    train_end_utc: str = A3_TRAIN_END_UTC
    validation_end_utc: str = A3_VAL_END_UTC
    test_end_utc: str = A3_TEST_END_UTC
    min_rows_per_split: int = 100
    enforce_a3_date_bounds: bool = True
    allow_null_imputation: bool = False
    selection_metric: str = "roc_auc"
    hyperparams: ModelHyperparams = field(default_factory=ModelHyperparams)
    log_level: str = "WARN"

    def __post_init__(self) -> None:
        if self.horizon_seconds != A3_HORIZON_SECONDS:
            raise ValueError(f"Horizon must remain {A3_HORIZON_SECONDS}s per Ticket A2.")
        if self.selection_metric not in ("roc_auc", "pr_auc", "f1_score"):
            raise ValueError(f"Unsupported selection_metric: {self.selection_metric}")
        if self.min_rows_per_split < 2:
            raise ValueError("min_rows_per_split must be >= 2.")

    @property
    def gold_session_features_path(self) -> Path:
        return self.lakehouse_root / "gold" / "session_features"

    @property
    def models_base_dir(self) -> Path:
        return self.lakehouse_root / "models" / "spark_mllib"

    @property
    def best_model_dir(self) -> Path:
        return self.models_base_dir / "best_pipeline_model"

    @property
    def reports_dir(self) -> Path:
        return self.models_base_dir / "reports"

    def to_delta_config(self) -> DeltaLakeConfig:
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
    def from_env(cls, env_file: Path | None = None) -> MLConfig:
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
            log_level=os.getenv("SPARK_LOG_LEVEL", "WARN").upper(),
        )
