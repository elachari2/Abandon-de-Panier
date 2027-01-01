"""Spark MLlib training, validation comparison, single test evaluation & model persistence (B7).

Strict ML discipline:
- Preprocessing and estimators fit ONLY on `train`.
- Candidate comparison and model selection strictly on `validation`.
- Selected best model evaluated ONCE on `test`.
- Persistent model saving refused if destination already exists unless explicitly allowed
  and never executed on unvalidated/non-representative data.
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.ml import PipelineModel
from pyspark.sql import DataFrame, SparkSession

from ml.config import ML_FEATURE_COLUMNS, MLConfig
from ml.evaluation import evaluate_predictions, evaluate_thresholds_on_validation
from ml.feature_importance import extract_feature_importance
from ml.models import ModelSpec, build_candidate_models


def train_and_evaluate_models(
    splits: dict[str, DataFrame],
    config: MLConfig,
    candidates: list[ModelSpec] | None = None,
    use_imputer: bool = False,
) -> dict[str, Any]:
    """Train all candidates on `train`, compare on `validation`, evaluate winner ONCE on `test`."""
    train_df = splits["train"].cache()
    val_df = splits["validation"].cache()
    test_df = splits["test"].cache()

    specs = candidates or build_candidate_models(
        hyperparams=config.hyperparams,
        feature_cols=ML_FEATURE_COLUMNS,
        use_imputer=use_imputer,
    )

    try:
        model_comparisons: list[dict[str, Any]] = []
        best_spec: ModelSpec | None = None
        best_model: PipelineModel | None = None
        best_val_score = -1.0
        best_train_metrics: dict[str, Any] = {}
        best_val_metrics: dict[str, Any] = {}

        for spec in specs:
            t_start = time.perf_counter()
            fitted_model = spec.pipeline.fit(train_df)
            elapsed_sec = round(time.perf_counter() - t_start, 3)

            train_preds = fitted_model.transform(train_df)
            val_preds = fitted_model.transform(val_df)

            train_metrics = evaluate_predictions(train_preds)
            val_metrics = evaluate_predictions(val_preds)
            importance = extract_feature_importance(fitted_model, ML_FEATURE_COLUMNS)

            # Overfitting indicator: train ROC-AUC minus validation ROC-AUC
            tr_auc = train_metrics.get("roc_auc")
            va_auc = val_metrics.get("roc_auc")
            auc_gap = round(tr_auc - va_auc, 6) if (tr_auc is not None and va_auc is not None) else None

            score_val = val_metrics.get(config.selection_metric)
            numeric_score = float(score_val) if score_val is not None else -1.0

            model_comparisons.append(
                {
                    "name": spec.name,
                    "family": spec.family,
                    "params": spec.params,
                    "uses_scaler": spec.uses_scaler,
                    "uses_imputer": spec.uses_imputer,
                    "train_time_seconds": elapsed_sec,
                    "train_metrics": train_metrics,
                    "validation_metrics": val_metrics,
                    "train_minus_val_roc_auc": auc_gap,
                    "feature_importance": importance,
                }
            )

            if numeric_score > best_val_score:
                best_val_score = numeric_score
                best_spec = spec
                best_model = fitted_model
                best_train_metrics = train_metrics
                best_val_metrics = val_metrics

        assert best_model is not None and best_spec is not None

        # Validation-only threshold study on selected model (NEVER tuned on Test)
        best_val_preds = best_model.transform(val_df)
        val_thresholds = evaluate_thresholds_on_validation(
            best_val_preds, thresholds=(0.3, 0.4, 0.45, 0.5, 0.55, 0.6, 0.7)
        )

        # Final out-of-time evaluation ONCE on Test set
        test_preds = best_model.transform(test_df)
        test_metrics = evaluate_predictions(test_preds)
        best_importance = extract_feature_importance(best_model, ML_FEATURE_COLUMNS)

        return {
            "selected_model_name": best_spec.name,
            "selected_model_family": best_spec.family,
            "selected_model_params": best_spec.params,
            "selection_metric": config.selection_metric,
            "best_validation_score": best_val_score,
            "model_comparisons": model_comparisons,
            "selected_train_metrics": best_train_metrics,
            "selected_validation_metrics": best_val_metrics,
            "validation_threshold_analysis": val_thresholds,
            "test_metrics": test_metrics,
            "selected_feature_importance": best_importance,
            "_best_pipeline_model": best_model,
        }
    finally:
        train_df.unpersist()
        val_df.unpersist()
        test_df.unpersist()


def save_spark_pipeline_model(
    model: PipelineModel,
    target_dir: Path | str,
    metadata: dict[str, Any],
    spark: SparkSession,
    overwrite: bool = False,
) -> Path:
    """Persist a fitted Spark `PipelineModel` alongside reproducible JSON metadata.

    Refuses to overwrite an existing saved model unless `overwrite=True` is explicitly passed.
    """
    out_path = Path(target_dir)
    if out_path.exists() and not overwrite:
        raise FileExistsError(
            f"Model path '{out_path}' already exists. Refusing to overwrite without explicit audit."
        )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    writer = model.write().overwrite() if overwrite else model.write()
    writer.save(str(out_path))

    full_meta = {
        **metadata,
        "spark_version": spark.version,
        "saved_at_utc": datetime.now(timezone.utc).isoformat(),
        "features": list(ML_FEATURE_COLUMNS),
        "model_path": str(out_path),
    }
    meta_path = out_path.parent / f"{out_path.name}_metadata.json"
    meta_path.write_text(json.dumps(full_meta, indent=2, default=str), encoding="utf-8")
    return out_path


def load_spark_pipeline_model(model_dir: Path | str) -> PipelineModel:
    """Reload a persisted Spark MLlib `PipelineModel`."""
    path = Path(model_dir)
    if not path.exists():
        raise FileNotFoundError(f"Saved Spark PipelineModel not found: {path}")
    return PipelineModel.load(str(path))
