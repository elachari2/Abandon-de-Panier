"""Integration & pipeline tests for B7 Spark MLlib (Items 13, 15, 16 + Real Audit Gate).

- Technical synthetic dataset is strictly isolated in temporary directories and NEVER
  mixed with project business datasets or used to claim business model performance.
- Also tests real source auditing against `/opt/lakehouse/gold/session_features` (1 row)
  and `analytics/data/processed/session_features_oct2019.parquet` (corrupted 1970 / NANOS),
  verifying that the pipeline refuses final training and persists NO final model.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

from ml.config import MLConfig, ModelHyperparams
from ml.data_validation import DataValidationError
from ml.pipeline import SparkMLPipelineRunner
from ml.training import load_spark_pipeline_model
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session
from tests.test_b7_data_validation import make_synthetic_ml_df


class TestB7Pipeline(unittest.TestCase):
    """Covers mandatory B7 test items 13, 15, 16 and live data-gate protection."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="b7_pipe_"))
        cls.spark = build_delta_spark_session(
            DeltaLakeConfig(app_name="b7-test-pipe", lakehouse_root=tmp, shuffle_partitions=2, log_level="ERROR"),
            with_kafka=False,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def _fast_hp(self) -> ModelHyperparams:
        return ModelHyperparams(
            lr_max_iter=20,
            rf_num_trees=10,
            rf_max_depth=4,
            rf_min_instances_per_node=1,
            gbt_max_iter=8,
            gbt_max_depth=3,
            gbt_min_instances_per_node=1,
            seed=42,
        )

    # Items 13, 15, 16: Full technical pipeline on isolated synthetic data, save/reload, reproducibility
    def test_end_to_end_synthetic_save_reload_and_reproducibility(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=30)
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ds_path = root / "synthetic_delta"
            df.write.format("delta").save(str(ds_path))

            cfg = MLConfig(
                lakehouse_root=root,
                min_rows_per_split=20,
                hyperparams=self._fast_hp(),
            )
            runner = SparkMLPipelineRunner(cfg, spark=self.spark)
            res1 = runner.run_training(source_path=ds_path, source_format="delta", save_model=True)

            # Verify 3 models compared, model saved & reloadable, overwrite blocked
            self.assertEqual(len(res1["training"]["model_comparisons"]), 3)
            saved_dir = Path(res1["saved_model_path"])
            self.assertTrue(saved_dir.is_dir())
            self.assertTrue((saved_dir.parent / f"{saved_dir.name}_metadata.json").is_file())

            with self.assertRaises(FileExistsError):
                runner.run_training(source_path=ds_path, source_format="delta", save_model=True, overwrite_model=False)

            reloaded = load_spark_pipeline_model(saved_dir)
            test_in = df.filter("temporal_split = 'test'").withColumn("label", df["target_purchased"].cast("double"))
            for c in ("view_count", "unique_products_viewed", "session_duration", "average_view_price",
                      "total_cart_value", "session_start_hour", "session_day_of_week", "has_pre_cart_view",
                      "has_zero_price_cart"):
                test_in = test_in.withColumn(c, test_in[c].cast("double"))
            preds = reloaded.transform(test_in)
            self.assertEqual(preds.count(), 30)

            # Reproducibility check (run 2 with same seed, no save)
            res2 = runner.run_training(source_path=ds_path, source_format="delta", save_model=False)
            self.assertEqual(res1["training"]["selected_model_name"], res2["training"]["selected_model_name"])
            self.assertEqual(res1["training"]["test_metrics"]["roc_auc"], res2["training"]["test_metrics"]["roc_auc"])
            self.assertEqual(res1["training"]["test_metrics"]["confusion_matrix"], res2["training"]["test_metrics"]["confusion_matrix"])

    # Real audit & safety stop condition on live `/opt/lakehouse/gold/session_features` (1 row)
    def test_real_sources_audit_blocks_non_representative_training(self) -> None:
        cfg = MLConfig(lakehouse_root=Path("/opt/lakehouse"), min_rows_per_split=100)
        runner = SparkMLPipelineRunner(cfg, spark=self.spark)
        audit = runner.audit_sources()
        self.assertFalse(audit["ready_for_representative_training"])
        self.assertFalse(audit["gold_session_features"]["validation"]["is_valid"])
        self.assertFalse(audit["analytics_parquet"]["loadable_in_spark"])

        # Attempting to train on 1-row Gold table MUST fail cleanly and save NOTHING
        with tempfile.TemporaryDirectory() as td:
            blocked_target = Path(td) / "blocked_model"
            with self.assertRaises(DataValidationError):
                runner.run_training(
                    source_path=cfg.gold_session_features_path,
                    source_format="delta",
                    save_model=True,
                    model_target_dir=blocked_target,
                )
            self.assertFalse(blocked_target.exists())


if __name__ == "__main__":
    unittest.main()
