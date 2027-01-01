"""End-to-end Spark MLlib pipeline orchestrator with strict audit gate (Ticket B7)."""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from ml.config import ML_FEATURE_COLUMNS, MLConfig
from ml.data_loader import (
    SourceLoadError,
    inspect_parquet_with_pandas_fallback,
    load_ml_dataframe,
)
from ml.data_validation import DataValidationError, prepare_ml_splits, validate_ml_dataset
from ml.training import save_spark_pipeline_model, train_and_evaluate_models
from streaming.lakehouse.delta_tables import build_delta_spark_session


def configure_logger(level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger("ml.spark_mllib")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger


class SparkMLPipelineRunner:
    """Audits ML sources and runs Spark MLlib training strictly when data pass all A2/A3 gates."""

    def __init__(
        self,
        config: MLConfig,
        spark: SparkSession | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.spark = spark
        self.logger = logger or configure_logger("INFO")

    def audit_sources(self) -> dict[str, Any]:
        """Audit Gold Delta table and analytics Parquet read-only without training."""
        owns_spark = self.spark is None
        spark = self.spark or build_delta_spark_session(self.config.to_delta_config(), with_kafka=False)
        self.spark = spark

        report: dict[str, Any] = {
            "spark_version": spark.version,
            "features_expected": list(ML_FEATURE_COLUMNS),
            "gold_session_features": {},
            "analytics_parquet": {},
            "ready_for_representative_training": False,
        }

        try:
            # 1. Audit Gold Delta table
            try:
                gold_df = load_ml_dataframe(spark, self.config.gold_session_features_path, source_format="delta")
                gold_val = validate_ml_dataset(gold_df, self.config)
                report["gold_session_features"] = {
                    "loadable_in_spark": True,
                    "path": str(self.config.gold_session_features_path),
                    "validation": gold_val.to_dict(),
                }
            except SourceLoadError as exc:
                report["gold_session_features"] = {
                    "loadable_in_spark": False,
                    "path": str(self.config.gold_session_features_path),
                    "error": str(exc),
                }

            # 2. Audit analytics Parquet
            try:
                pq_df = load_ml_dataframe(spark, self.config.analytics_parquet_path, source_format="parquet")
                pq_val = validate_ml_dataset(pq_df, self.config)
                report["analytics_parquet"] = {
                    "loadable_in_spark": True,
                    "path": str(self.config.analytics_parquet_path),
                    "validation": pq_val.to_dict(),
                }
            except SourceLoadError as exc:
                report["analytics_parquet"] = {
                    "loadable_in_spark": False,
                    "path": str(self.config.analytics_parquet_path),
                    "spark_load_error": str(exc),
                    "forensic_pandas_audit": inspect_parquet_with_pandas_fallback(
                        self.config.analytics_parquet_path
                    ),
                }

            gold_ok = bool(report["gold_session_features"].get("validation", {}).get("is_valid", False))
            pq_ok = bool(report["analytics_parquet"].get("validation", {}).get("is_valid", False))
            report["ready_for_representative_training"] = gold_ok or pq_ok
            return report
        finally:
            if owns_spark:
                spark.stop()

    def run_training(
        self,
        source_path: Path | str,
        source_format: str = "auto",
        save_model: bool = True,
        overwrite_model: bool = False,
        model_target_dir: Path | str | None = None,
        log_to_mlflow: bool = False,
        register_in_mlflow: bool = False,
        mlflow_config: Any | None = None,
    ) -> dict[str, Any]:
        """Validate source strictly, then run train/val/test Spark MLlib pipeline.

        Raises `DataValidationError` and refuses to train or save a model if ANY
        A2/A3/B7 validation gate fails.
        """
        owns_spark = self.spark is None
        spark = self.spark or build_delta_spark_session(self.config.to_delta_config(), with_kafka=False)
        self.spark = spark

        try:
            raw_df = load_ml_dataframe(spark, source_path, source_format=source_format)
            val_report = validate_ml_dataset(raw_df, self.config)
            if not val_report.is_valid:
                raise DataValidationError(
                    "Refusing to train on non-compliant/non-representative dataset: "
                    + " | ".join(val_report.errors)
                )

            splits, prep_stats = prepare_ml_splits(raw_df, self.config)
            has_feature_nulls = any(
                k != "target_purchased" for k in val_report.stats.get("null_counts", {})
            )
            use_imputer = bool(self.config.allow_null_imputation and has_feature_nulls)

            results = train_and_evaluate_models(
                splits=splits,
                config=self.config,
                use_imputer=use_imputer,
            )
            best_model = results.pop("_best_pipeline_model")

            saved_path: str | None = None
            if save_model:
                target = Path(model_target_dir) if model_target_dir is not None else self.config.best_model_dir
                saved = save_spark_pipeline_model(
                    model=best_model,
                    target_dir=target,
                    metadata={
                        "source_path": str(source_path),
                        "selected_model_name": results["selected_model_name"],
                        "selected_model_family": results["selected_model_family"],
                        "selected_model_params": results["selected_model_params"],
                        "horizon_seconds": self.config.horizon_seconds,
                        "splits": val_report.stats.get("splits", {}),
                        "validation_metrics": results["selected_validation_metrics"],
                        "test_metrics": results["test_metrics"],
                    },
                    spark=spark,
                    overwrite=overwrite_model,
                )
                saved_path = str(saved)

            output = {
                "spark_version": spark.version,
                "source_path": str(source_path),
                "validation": val_report.to_dict(),
                "preparation": prep_stats,
                "training": results,
                "saved_model_path": saved_path,
            }
            if save_model:
                self.config.reports_dir.mkdir(parents=True, exist_ok=True)
                summary_file = self.config.reports_dir / "b7_training_summary.json"
                summary_file.write_text(json.dumps(output, indent=2, default=str), encoding="utf-8")
                output["summary_report_path"] = str(summary_file)

            if log_to_mlflow:
                from ml.mlflow_config import MLflowConfig
                from ml.mlflow_tracking import log_future_training_to_mlflow

                mf_cfg = mlflow_config if mlflow_config is not None else MLflowConfig.from_env()
                output["mlflow"] = log_future_training_to_mlflow(
                    config=mf_cfg,
                    pipeline_output=output,
                    best_model=best_model if register_in_mlflow else None,
                    register_model=register_in_mlflow,
                )

            self.logger.info("Finished Spark MLlib pipeline summary=%s", json.dumps(output, default=str))
            return output
        finally:
            if owns_spark:
                spark.stop()
