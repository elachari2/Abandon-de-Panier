"""Unit tests for B7 Spark MLlib candidate models and interpretability (Item 12)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from ml.config import ML_FEATURE_COLUMNS, MLConfig, ModelHyperparams
from ml.data_validation import prepare_ml_splits
from ml.feature_importance import extract_feature_importance
from ml.models import build_candidate_models
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session
from tests.test_b7_data_validation import make_synthetic_ml_df


class TestB7Models(unittest.TestCase):
    """Covers mandatory B7 test item 12 (LR, RF, GBT construction & feature importance)."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="b7_mod_"))
        cls.spark = build_delta_spark_session(
            DeltaLakeConfig(app_name="b7-test-models", lakehouse_root=tmp, shuffle_partitions=2, log_level="ERROR"),
            with_kafka=False,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_three_models_build_fit_and_expose_interpretability(self) -> None:
        hp = ModelHyperparams(
            lr_max_iter=20,
            rf_num_trees=10,
            rf_max_depth=4,
            rf_min_instances_per_node=1,
            gbt_max_iter=8,
            gbt_max_depth=3,
            gbt_min_instances_per_node=1,
            seed=42,
        )
        specs = build_candidate_models(hyperparams=hp)
        self.assertEqual([s.name for s in specs], ["logistic_regression", "random_forest", "gbt_classifier"])
        self.assertTrue(specs[0].uses_scaler)
        self.assertFalse(specs[1].uses_scaler)
        self.assertFalse(specs[2].uses_scaler)

        df = make_synthetic_ml_df(self.spark, n_per_split=24)
        splits, _ = prepare_ml_splits(df, MLConfig(min_rows_per_split=10))

        for spec in specs:
            model = spec.pipeline.fit(splits["train"])
            preds = model.transform(splits["validation"])
            self.assertIn("probability", preds.columns)
            self.assertIn("prediction", preds.columns)
            imp = extract_feature_importance(model, ML_FEATURE_COLUMNS)
            self.assertEqual(len(imp["features"]), len(ML_FEATURE_COLUMNS))


if __name__ == "__main__":
    unittest.main()
