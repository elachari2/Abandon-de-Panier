"""Machine Learning & MLflow pipeline for abandoned cart prediction (Ticket B6).

Strictly enforces A1/A2/A3 rules:
- 9 causal features (`BASE_MODEL_FEATURES`, excluding constant features at t0)
- H = 7200s target (`target_purchased`)
- Multi-user sessions and `right_censor_margin` (Oct 31) excluded via `prepare_training_dataset`
- Strict out-of-time split: Train (Oct 1-20), Validation (Oct 21-25), Test (Oct 26-30)
- Hyperparameter selection strictly on Validation; Test used once for final evaluation

Uses scikit-learn when available, and automatically falls back to pure-NumPy/SciPy
implementations if Windows Application Control blocks scikit-learn Cython `.pyd` DLLs.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")

import joblib
import mlflow
import numpy as np
import pandas as pd
from scipy.optimize import minimize
from scipy.special import expit

from analytics.src.feature_engineering import BASE_MODEL_FEATURES, prepare_training_dataset


class PureNumpyLogisticRegression:
    """L2-regularized Logistic Regression solved via L-BFGS-B in pure NumPy/SciPy."""

    def __init__(self, c_reg: float = 1.0, max_iter: int = 200) -> None:
        self.c_reg = c_reg
        self.max_iter = max_iter
        self.mean_: np.ndarray | None = None
        self.scale_: np.ndarray | None = None
        self.weights_: np.ndarray | None = None
        self.bias_: float = 0.0

    def fit(self, X: np.ndarray, y: np.ndarray) -> PureNumpyLogisticRegression:
        self.mean_ = np.mean(X, axis=0)
        self.scale_ = np.where(np.std(X, axis=0) > 1e-12, np.std(X, axis=0), 1.0)
        Xs = (X - self.mean_) / self.scale_
        n, d = Xs.shape
        l2 = 1.0 / max(self.c_reg * n, 1e-9)

        def loss_and_grad(params: np.ndarray) -> tuple[float, np.ndarray]:
            w = params[:d]
            b = params[d]
            logits = Xs @ w + b
            probs = expit(logits)
            eps = 1e-12
            bce = -np.mean(y * np.log(probs + eps) + (1.0 - y) * np.log(1.0 - probs + eps))
            reg = 0.5 * l2 * float(np.sum(w * w))
            diff = (probs - y) / n
            grad_w = Xs.T @ diff + l2 * w
            grad_b = float(np.sum(diff))
            return float(bce + reg), np.concatenate([grad_w, [grad_b]])

        init = np.zeros(d + 1, dtype=np.float64)
        res = minimize(loss_and_grad, init, jac=True, method="L-BFGS-B", options={"maxiter": self.max_iter})
        self.weights_ = res.x[:d]
        self.bias_ = float(res.x[d])
        return self

    def predict_proba(self, X: np.ndarray) -> np.ndarray:
        assert self.mean_ is not None and self.scale_ is not None and self.weights_ is not None
        Xs = (X - self.mean_) / self.scale_
        p1 = expit(Xs @ self.weights_ + self.bias_)
        return np.column_stack([1.0 - p1, p1])


class PureNumpyGaussianNB:
    """Gaussian Naive Bayes classifier in pure NumPy."""

    def __init__(self, var_smoothing: float = 1e-9) -> None:
        self.var_smoothing = var_smoothing
        self.priors_: np.ndarray | None = None
        self.means_: np.ndarray | None = None
        self.vars_: np.ndarray | None = None

    def fit(self, X: np.ndarray, y: np.ndarray) -> PureNumpyGaussianNB:
        eps = self.var_smoothing * float(np.var(X, axis=0).max() + 1e-12)
        self.priors_ = np.array([np.mean(y == 0), np.mean(y == 1)], dtype=np.float64)
        self.means_ = np.vstack([np.mean(X[y == 0], axis=0), np.mean(X[y == 1], axis=0)])
        self.vars_ = np.vstack([np.var(X[y == 0], axis=0) + eps, np.var(X[y == 1], axis=0) + eps])
        return self

    def predict_proba(self, X: np.ndarray) -> np.ndarray:
        assert self.priors_ is not None and self.means_ is not None and self.vars_ is not None
        log_probs = []
        for c in (0, 1):
            lp = np.log(self.priors_[c] + 1e-12) - 0.5 * np.sum(
                np.log(2.0 * np.pi * self.vars_[c]) + ((X - self.means_[c]) ** 2) / self.vars_[c],
                axis=1,
            )
            log_probs.append(lp)
        stacked = np.column_stack(log_probs)
        stacked -= np.max(stacked, axis=1, keepdims=True)
        probs = np.exp(stacked)
        probs /= np.sum(probs, axis=1, keepdims=True)
        return probs


class PureNumpyBoostedStumps:
    """Gradient Boosted Decision Stumps (log-loss) in pure NumPy/SciPy."""

    def __init__(self, n_estimators: int = 40, learning_rate: float = 0.15, n_bins: int = 16) -> None:
        self.n_estimators = n_estimators
        self.learning_rate = learning_rate
        self.n_bins = n_bins
        self.base_score_: float = 0.0
        self.stumps_: list[tuple[int, float, float, float]] = []

    def fit(self, X: np.ndarray, y: np.ndarray) -> PureNumpyBoostedStumps:
        p0 = float(np.clip(np.mean(y), 1e-5, 1.0 - 1e-5))
        self.base_score_ = float(np.log(p0 / (1.0 - p0)))
        raw = np.full(len(y), self.base_score_, dtype=np.float64)
        self.stumps_ = []

        n_features = X.shape[1]
        thresholds_per_feat = [
            np.unique(np.quantile(X[:, j], np.linspace(0.05, 0.95, self.n_bins)))
            for j in range(n_features)
        ]

        for _ in range(self.n_estimators):
            probs = expit(raw)
            grad = y - probs  # negative gradient of log-loss
            hess = np.maximum(probs * (1.0 - probs), 1e-6)

            best_gain = -1.0
            best_stump = (0, 0.0, 0.0, 0.0)
            total_g = float(np.sum(grad))
            total_h = float(np.sum(hess))
            parent_score = (total_g * total_g) / (total_h + 1.0)

            for j in range(n_features):
                col = X[:, j]
                for thr in thresholds_per_feat[j]:
                    left = col <= thr
                    g_l = float(np.sum(grad[left]))
                    h_l = float(np.sum(hess[left]))
                    g_r = total_g - g_l
                    h_r = total_h - h_l
                    if h_l < 1.0 or h_r < 1.0:
                        continue
                    gain = (g_l * g_l) / (h_l + 1.0) + (g_r * g_r) / (h_r + 1.0) - parent_score
                    if gain > best_gain:
                        best_gain = gain
                        val_l = g_l / (h_l + 1.0)
                        val_r = g_r / (h_r + 1.0)
                        best_stump = (j, float(thr), float(val_l), float(val_r))

            j, thr, val_l, val_r = best_stump
            self.stumps_.append(best_stump)
            step = np.where(X[:, j] <= thr, val_l, val_r)
            raw += self.learning_rate * step
        return self

    def predict_proba(self, X: np.ndarray) -> np.ndarray:
        raw = np.full(len(X), self.base_score_, dtype=np.float64)
        for j, thr, val_l, val_r in self.stumps_:
            raw += self.learning_rate * np.where(X[:, j] <= thr, val_l, val_r)
        p1 = expit(raw)
        return np.column_stack([1.0 - p1, p1])


def _roc_auc_exact(y_true: np.ndarray, y_prob: np.ndarray) -> float:
    """Compute exact ROC-AUC via rank statistics (Mann-Whitney U) without sklearn Cython DLLs."""
    n_pos = int(np.sum(y_true == 1))
    n_neg = int(np.sum(y_true == 0))
    if n_pos == 0 or n_neg == 0:
        return 0.5
    order = np.argsort(y_prob, kind="mergesort")
    sorted_y = y_true[order]
    ranks = np.arange(1, len(y_true) + 1, dtype=np.float64)
    # Average ranks for ties
    sorted_p = y_prob[order]
    tie_starts = np.flatnonzero(np.concatenate([[True], sorted_p[1:] != sorted_p[:-1]]))
    tie_ends = np.concatenate([tie_starts[1:], [len(y_true)]])
    for s, e in zip(tie_starts, tie_ends):
        if e - s > 1:
            ranks[s:e] = np.mean(ranks[s:e])
    sum_ranks_pos = float(np.sum(ranks[sorted_y == 1]))
    return float((sum_ranks_pos - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg))


def compute_classification_metrics(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    y_prob: np.ndarray,
) -> dict[str, Any]:
    """Compute all mandatory B6 classification metrics and confusion matrix."""
    tp = int(np.sum((y_true == 1) & (y_pred == 1)))
    tn = int(np.sum((y_true == 0) & (y_pred == 0)))
    fp = int(np.sum((y_true == 0) & (y_pred == 1)))
    fn = int(np.sum((y_true == 1) & (y_pred == 0)))
    total = tp + tn + fp + fn
    acc = (tp + tn) / total if total > 0 else 0.0
    prec = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    rec = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2.0 * prec * rec) / (prec + rec) if (prec + rec) > 0 else 0.0
    return {
        "accuracy": float(acc),
        "precision": float(prec),
        "recall": float(rec),
        "f1_score": float(f1),
        "roc_auc": _roc_auc_exact(y_true, y_prob),
        "confusion_matrix": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
    }


def _build_candidates() -> tuple[str, list[tuple[str, Any, dict[str, Any]]]]:
    try:
        from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
        from sklearn.linear_model import LogisticRegression
        from sklearn.pipeline import Pipeline
        from sklearn.preprocessing import StandardScaler

        return "scikit-learn", [
            (
                "logistic_regression_c1",
                Pipeline([("scaler", StandardScaler()), ("clf", LogisticRegression(C=1.0, max_iter=500, random_state=42))]),
                {"model_family": "LogisticRegression", "C": 1.0, "max_iter": 500},
            ),
            (
                "random_forest_d10",
                RandomForestClassifier(n_estimators=80, max_depth=10, min_samples_leaf=50, n_jobs=-1, random_state=42),
                {"model_family": "RandomForestClassifier", "n_estimators": 80, "max_depth": 10},
            ),
            (
                "hist_gradient_boosting_lr008",
                HistGradientBoostingClassifier(max_iter=120, learning_rate=0.08, max_leaf_nodes=31, random_state=42),
                {"model_family": "HistGradientBoostingClassifier", "max_iter": 120, "learning_rate": 0.08},
            ),
        ]
    except ImportError:
        return "pure-numpy-scipy", [
            (
                "logistic_regression_c1",
                PureNumpyLogisticRegression(c_reg=1.0, max_iter=200),
                {"model_family": "PureNumpyLogisticRegression", "C": 1.0, "max_iter": 200},
            ),
            (
                "logistic_regression_c01",
                PureNumpyLogisticRegression(c_reg=0.1, max_iter=200),
                {"model_family": "PureNumpyLogisticRegression", "C": 0.1, "max_iter": 200},
            ),
            (
                "gaussian_nb",
                PureNumpyGaussianNB(),
                {"model_family": "PureNumpyGaussianNB", "var_smoothing": 1e-9},
            ),
            (
                "boosted_stumps_40",
                PureNumpyBoostedStumps(n_estimators=40, learning_rate=0.15, n_bins=16),
                {"model_family": "PureNumpyBoostedStumps", "n_estimators": 40, "learning_rate": 0.15},
            ),
            (
                "boosted_stumps_80",
                PureNumpyBoostedStumps(n_estimators=80, learning_rate=0.10, n_bins=20),
                {"model_family": "PureNumpyBoostedStumps", "n_estimators": 80, "learning_rate": 0.10},
            ),
        ]


def run_ml_training_pipeline(
    parquet_path: Path = Path("analytics/data/processed/session_features_oct2019.parquet"),
    tracking_uri: str = "file:./ml/mlruns",
    output_dir: Path = Path("ml/artifacts"),
    experiment_name: str = "panier-abandon-oct2019-h2h",
) -> dict[str, Any]:
    """Train, compare on validation, select best model, evaluate once on test, and log to MLflow."""
    output_dir.mkdir(parents=True, exist_ok=True)
    import pyarrow.parquet as pq_mod

    needed_cols = list(BASE_MODEL_FEATURES) + ["temporal_split", "is_multi_user_session", "target_purchased"]
    raw_df = pq_mod.ParquetFile(parquet_path).read(columns=needed_cols).to_pandas()
    df = prepare_training_dataset(raw_df, exclude_multi_user=True, exclude_right_censor_margin=True)

    features = list(BASE_MODEL_FEATURES)
    train_df = df[df["temporal_split"] == "train"]
    val_df = df[df["temporal_split"] == "validation"]
    test_df = df[df["temporal_split"] == "test"]

    X_train, y_train = train_df[features].to_numpy(dtype=np.float64), train_df["target_purchased"].to_numpy(dtype=np.int32)
    X_val, y_val = val_df[features].to_numpy(dtype=np.float64), val_df["target_purchased"].to_numpy(dtype=np.int32)
    X_test, y_test = test_df[features].to_numpy(dtype=np.float64), test_df["target_purchased"].to_numpy(dtype=np.int32)

    class_distribution = {
        "train": {"n": int(len(y_train)), "pos_rate": float(y_train.mean())},
        "validation": {"n": int(len(y_val)), "pos_rate": float(y_val.mean())},
        "test": {"n": int(len(y_test)), "pos_rate": float(y_test.mean())},
    }

    backend, candidates = _build_candidates()
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(experiment_name)

    validation_results: list[dict[str, Any]] = []
    best_model_name = ""
    best_model = None
    best_val_auc = -1.0
    best_run_id = ""

    for name, estimator, params in candidates:
        with mlflow.start_run(run_name=name) as run:
            mlflow.log_params(
                {**params, "backend": backend, "horizon_seconds": 7200, "num_features": len(features), "features": ",".join(features)}
            )
            estimator.fit(X_train, y_train)
            val_prob = estimator.predict_proba(X_val)[:, 1]
            val_pred = (val_prob >= 0.5).astype(np.int32)
            val_metrics = compute_classification_metrics(y_val, val_pred, val_prob)

            mlflow.log_metrics(
                {
                    "val_accuracy": val_metrics["accuracy"],
                    "val_precision": val_metrics["precision"],
                    "val_recall": val_metrics["recall"],
                    "val_f1_score": val_metrics["f1_score"],
                    "val_roc_auc": val_metrics["roc_auc"],
                }
            )
            art_file = output_dir / f"{name}.joblib"
            joblib.dump(estimator, art_file)
            mlflow.log_artifact(str(art_file))

            validation_results.append({"name": name, "run_id": run.info.run_id, "params": params, "val_metrics": val_metrics})
            if val_metrics["roc_auc"] > best_val_auc:
                best_val_auc = val_metrics["roc_auc"]
                best_model_name = name
                best_model = estimator
                best_run_id = run.info.run_id

    assert best_model is not None

    # Final evaluation ONCE on out-of-time Test set (Oct 26-30)
    test_prob = best_model.predict_proba(X_test)[:, 1]
    test_pred = (test_prob >= 0.5).astype(np.int32)
    test_metrics = compute_classification_metrics(y_test, test_pred, test_prob)

    model_file = output_dir / "best_abandoned_cart_model.joblib"
    joblib.dump(best_model, model_file)

    with mlflow.start_run(run_name=f"final_selected_{best_model_name}"):
        mlflow.log_params({"selected_model": best_model_name, "backend": backend, "source_val_run_id": best_run_id, "horizon_seconds": 7200})
        mlflow.log_metrics(
            {
                "test_accuracy": test_metrics["accuracy"],
                "test_precision": test_metrics["precision"],
                "test_recall": test_metrics["recall"],
                "test_f1_score": test_metrics["f1_score"],
                "test_roc_auc": test_metrics["roc_auc"],
            }
        )
        mlflow.log_artifact(str(model_file))

    summary = {
        "backend": backend,
        "experiment_name": experiment_name,
        "tracking_uri": tracking_uri,
        "features": features,
        "class_distribution": class_distribution,
        "validation_comparison": validation_results,
        "selected_model": best_model_name,
        "selected_run_id": best_run_id,
        "test_metrics": test_metrics,
        "model_artifact_path": str(model_file),
    }
    summary_path = output_dir / "ml_training_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


if __name__ == "__main__":
    res = run_ml_training_pipeline()
    print(json.dumps({"backend": res["backend"], "selected_model": res["selected_model"], "test_metrics": res["test_metrics"]}, indent=2))
