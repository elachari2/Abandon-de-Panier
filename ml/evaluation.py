"""Binary classification evaluation metrics for Spark MLlib (Ticket B7).

Computes Accuracy, Precision, Recall, F1-score, ROC-AUC, PR-AUC, confusion matrix
(`tp`, `fp`, `tn`, `fn`), and per-class metrics (`class_0`, `class_1`) via distributed
Spark aggregations (never collecting full prediction DataFrames to the driver).
"""

from __future__ import annotations

from typing import Any

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _safe_div(num: float, den: float) -> float:
    return float(num / den) if den > 0 else 0.0


def evaluate_predictions(
    predictions_df: DataFrame,
    label_col: str = "label",
    prediction_col: str = "prediction",
    raw_prediction_col: str = "rawPrediction",
) -> dict[str, Any]:
    """Compute complete binary classification metrics & confusion matrix in Spark."""
    # Confusion matrix via single distributed aggregation (max 4 rows collected)
    cm_rows = (
        predictions_df.groupBy(
            F.col(label_col).cast("int").alias("y_true"),
            F.col(prediction_col).cast("int").alias("y_pred"),
        )
        .count()
        .collect()
    )
    counts = {(int(r["y_true"]), int(r["y_pred"])): int(r["count"]) for r in cm_rows}
    tp = counts.get((1, 1), 0)
    fp = counts.get((0, 1), 0)
    tn = counts.get((0, 0), 0)
    fn = counts.get((1, 0), 0)
    total = tp + fp + tn + fn

    accuracy = _safe_div(tp + tn, total)
    precision_1 = _safe_div(tp, tp + fp)
    recall_1 = _safe_div(tp, tp + fn)
    f1_1 = _safe_div(2.0 * precision_1 * recall_1, precision_1 + recall_1)

    precision_0 = _safe_div(tn, tn + fn)
    recall_0 = _safe_div(tn, tn + fp)
    f1_0 = _safe_div(2.0 * precision_0 * recall_0, precision_0 + recall_0)

    roc_auc: float | None = None
    pr_auc: float | None = None
    if (tp + fn) > 0 and (tn + fp) > 0:
        roc_eval = BinaryClassificationEvaluator(
            labelCol=label_col,
            rawPredictionCol=raw_prediction_col,
            metricName="areaUnderROC",
        )
        pr_eval = BinaryClassificationEvaluator(
            labelCol=label_col,
            rawPredictionCol=raw_prediction_col,
            metricName="areaUnderPR",
        )
        roc_auc = float(roc_eval.evaluate(predictions_df))
        pr_auc = float(pr_eval.evaluate(predictions_df))

    return {
        "rows_evaluated": total,
        "accuracy": round(accuracy, 6),
        "precision": round(precision_1, 6),
        "recall": round(recall_1, 6),
        "f1_score": round(f1_1, 6),
        "roc_auc": round(roc_auc, 6) if roc_auc is not None else None,
        "pr_auc": round(pr_auc, 6) if pr_auc is not None else None,
        "confusion_matrix": {"tp": tp, "fp": fp, "tn": tn, "fn": fn},
        "per_class": {
            "class_0_abandoned": {
                "precision": round(precision_0, 6),
                "recall": round(recall_0, 6),
                "f1_score": round(f1_0, 6),
                "support": tn + fp,
            },
            "class_1_purchased": {
                "precision": round(precision_1, 6),
                "recall": round(recall_1, 6),
                "f1_score": round(f1_1, 6),
                "support": tp + fn,
            },
        },
    }


def evaluate_thresholds_on_validation(
    val_predictions_df: DataFrame,
    thresholds: tuple[float, ...] = (0.3, 0.4, 0.5, 0.6, 0.7),
    label_col: str = "label",
    probability_col: str = "probability",
) -> list[dict[str, Any]]:
    """Study alternative classification thresholds strictly on the Validation set.

    NEVER call on Test for threshold tuning.
    """
    with_p1 = val_predictions_df.withColumn("_p1", vector_to_array(F.col(probability_col))[1])
    results: list[dict[str, Any]] = []
    for thr in thresholds:
        scored = with_p1.withColumn(
            "_thr_pred",
            F.when(F.col("_p1") >= F.lit(float(thr)), F.lit(1.0)).otherwise(F.lit(0.0)),
        )
        m = evaluate_predictions(scored, label_col=label_col, prediction_col="_thr_pred")
        results.append(
            {
                "threshold": float(thr),
                "accuracy": m["accuracy"],
                "precision": m["precision"],
                "recall": m["recall"],
                "f1_score": m["f1_score"],
                "confusion_matrix": m["confusion_matrix"],
            }
        )
    return results
