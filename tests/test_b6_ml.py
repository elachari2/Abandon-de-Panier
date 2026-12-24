"""Unit tests for ML & MLflow pipeline (Ticket B6)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from analytics.src.feature_engineering import BASE_MODEL_FEATURES
from ml.train_pipeline import compute_classification_metrics, run_ml_training_pipeline


class TestB6MLPipeline(unittest.TestCase):
    """Verify metric calculations and end-to-end MLflow training on synthetic causal data."""

    def test_compute_classification_metrics(self) -> None:
        y_true = np.array([0, 0, 1, 1])
        y_pred = np.array([0, 1, 1, 1])
        y_prob = np.array([0.1, 0.6, 0.8, 0.9])
        m = compute_classification_metrics(y_true, y_pred, y_prob)
        self.assertAlmostEqual(m["accuracy"], 0.75)
        self.assertEqual(m["confusion_matrix"]["tp"], 2)
        self.assertEqual(m["confusion_matrix"]["fp"], 1)
        self.assertGreater(m["roc_auc"], 0.8)

    def test_mlflow_pipeline_runs_on_synthetic_splits(self) -> None:
        rng = np.random.default_rng(42)
        rows = []
        for split, n in (("train", 120), ("validation", 60), ("test", 60)):
            for i in range(n):
                y = int(i % 2)
                rows.append(
                    {
                        "user_session": f"{split}_{i}",
                        "user_id": i + 1,
                        "t0_first_cart_time": pd.Timestamp("2019-10-10", tz="UTC"),
                        "temporal_split": split,
                        "view_count": int(5 + y * 3 + rng.integers(0, 3)),
                        "cart_count": 1,
                        "unique_products_viewed": int(2 + y),
                        "unique_products_added": 1,
                        "session_duration": float(60 + y * 120),
                        "average_view_price": float(50.0 + rng.normal(0, 5)),
                        "total_cart_value": float(100.0 + y * 50.0),
                        "session_start_hour": int(i % 24),
                        "session_day_of_week": int(i % 7),
                        "has_pre_cart_view": 1,
                        "has_zero_price_cart": 0,
                        "is_multi_user_session": 0,
                        "target_purchased": y,
                    }
                )
        df = pd.DataFrame(rows)
        with tempfile.TemporaryDirectory() as tmpdir:
            pq = Path(tmpdir) / "features.parquet"
            out_dir = Path(tmpdir) / "artifacts"
            mlruns = Path(tmpdir) / "mlruns"
            df.to_parquet(pq, index=False)

            res = run_ml_training_pipeline(
                parquet_path=pq,
                tracking_uri=mlruns.as_uri(),
                output_dir=out_dir,
                experiment_name="test-b6",
            )
            self.assertEqual(res["features"], list(BASE_MODEL_FEATURES))
            self.assertGreaterEqual(len(res["validation_comparison"]), 3)
            self.assertTrue((out_dir / "best_abandoned_cart_model.joblib").is_file())
            self.assertGreater(res["test_metrics"]["roc_auc"], 0.7)


if __name__ == "__main__":
    unittest.main()
