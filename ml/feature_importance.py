"""Feature importance & coefficient interpretability for Spark MLlib models (B7).

Extracts:
- Normalized impurity feature importances for `RandomForestClassificationModel`
  and `GBTClassificationModel`.
- Standardized signed coefficients & intercept (with preprocessing context) for
  `LogisticRegressionModel`.

Note: statistical feature importance / linear coefficients do NOT imply causality.
"""

from __future__ import annotations

from typing import Any

from pyspark.ml import PipelineModel
from pyspark.ml.classification import (
    GBTClassificationModel,
    LogisticRegressionModel,
    RandomForestClassificationModel,
)
from pyspark.ml.feature import StandardScalerModel

from ml.config import ML_FEATURE_COLUMNS


def extract_feature_importance(
    pipeline_model: PipelineModel,
    feature_cols: tuple[str, ...] = ML_FEATURE_COLUMNS,
) -> dict[str, Any]:
    """Extract ordered feature importances or standardized linear coefficients."""
    estimator_model = pipeline_model.stages[-1]
    has_scaler = any(isinstance(s, StandardScalerModel) for s in pipeline_model.stages)

    if isinstance(estimator_model, (RandomForestClassificationModel, GBTClassificationModel)):
        raw_imp = estimator_model.featureImportances.toArray().tolist()
        ranked = sorted(
            [
                {"feature": feat, "importance": round(float(val), 6)}
                for feat, val in zip(feature_cols, raw_imp)
            ],
            key=lambda x: x["importance"],
            reverse=True,
        )
        return {
            "model_type": type(estimator_model).__name__,
            "method": "tree_impurity_importance",
            "standardized_space": False,
            "note": "Tree impurity importances measure predictive split contribution, not causal effect.",
            "features": ranked,
        }

    if isinstance(estimator_model, LogisticRegressionModel):
        coefs = estimator_model.coefficients.toArray().tolist()
        ranked = sorted(
            [
                {
                    "feature": feat,
                    "coefficient": round(float(val), 6),
                    "abs_coefficient": round(abs(float(val)), 6),
                    "direction": "positive_towards_purchase" if val > 0 else ("negative_towards_abandon" if val < 0 else "neutral"),
                }
                for feat, val in zip(feature_cols, coefs)
            ],
            key=lambda x: x["abs_coefficient"],
            reverse=True,
        )
        return {
            "model_type": "LogisticRegressionModel",
            "method": "standardized_logistic_coefficients" if has_scaler else "raw_logistic_coefficients",
            "standardized_space": has_scaler,
            "intercept": round(float(estimator_model.intercept), 6),
            "note": (
                "Coefficients are expressed per 1-SD change (StandardScaler learned on train) "
                "and indicate statistical log-odds association, not causal effect."
            ),
            "features": ranked,
        }

    return {
        "model_type": type(estimator_model).__name__,
        "method": "unsupported",
        "features": [],
    }
