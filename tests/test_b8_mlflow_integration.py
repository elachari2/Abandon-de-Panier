"""Real integration tests against the live MLflow Tracking Server & Registry (Ticket B8).

Tests against `http://mlflow:5000` (PostgreSQL backend store + persistent `mlflow_artifacts`
volume) without retraining B7 or altering `/opt/lakehouse/models/spark_mllib/`.
"""

from __future__ import annotations

import hashlib
import unittest
from pathlib import Path

from mlflow.tracking import MlflowClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ml.config import MLConfig
from ml.data_loader import load_ml_dataframe
from ml.data_validation import prepare_ml_splits
from ml.mlflow_config import MLflowConfig, check_tracking_server
from ml.mlflow_registry import (
    register_historical_b7_gbt_model,
    verify_registered_model_equivalence,
)
from ml.mlflow_tracking import register_historical_b7_runs
from streaming.lakehouse.delta_tables import build_delta_spark_session

SPARK_ML_PARQUET = Path("/opt/project/data/processed/session_features_oct2019_spark.parquet")


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


class TestB8MLflowIntegration(unittest.TestCase):
    """End-to-end integration tests on the live MLflow Tracking Server & Model Registry."""

    spark: SparkSession
    ml_cfg: MLConfig
    mf_cfg: MLflowConfig

    @classmethod
    def setUpClass(cls) -> None:
        cls.ml_cfg = MLConfig.from_env()
        cls.mf_cfg = MLflowConfig.from_env()
        cls.spark = build_delta_spark_session(cls.ml_cfg.to_delta_config(), with_kafka=False)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_01_tracking_server_healthy(self) -> None:
        info = check_tracking_server(self.mf_cfg.tracking_uri)
        self.assertTrue(info["healthy"])
        self.assertEqual(info["status_code"], 200)

    def test_02_historical_b7_runs_registry_idempotence_and_immutability(self) -> None:
        summary_sha_before = _sha256(self.mf_cfg.b7_summary_path)
        meta_sha_before = _sha256(self.mf_cfg.b7_metadata_path)

        # Run 1 (creates or reuses idempotently)
        track1 = register_historical_b7_runs(self.mf_cfg)
        self.assertEqual(len(track1["runs"]), 3)
        gbt_run = next(r for r in track1["runs"] if r["model_name"] == "gbt_classifier")
        lr_run = next(r for r in track1["runs"] if r["model_name"] == "logistic_regression")
        rf_run = next(r for r in track1["runs"] if r["model_name"] == "random_forest")

        reg1 = register_historical_b7_gbt_model(self.spark, self.mf_cfg, gbt_run["run_id"])
        self.assertEqual(reg1["registered_model_name"], self.mf_cfg.registered_model_name)

        # Verify exact B7 reference metrics & strict partition separation on live server
        client = MlflowClient(tracking_uri=self.mf_cfg.tracking_uri)
        gbt_live = client.get_run(gbt_run["run_id"])
        self.assertAlmostEqual(gbt_live.data.metrics["test_roc_auc"], 0.612566, places=6)
        self.assertAlmostEqual(gbt_live.data.metrics["test_pr_auc"], 0.632839, places=6)
        self.assertAlmostEqual(gbt_live.data.metrics["val_roc_auc"], 0.605066, places=6)
        self.assertEqual(int(gbt_live.data.metrics["test_cm_tp"]), 20148)
        self.assertEqual(int(gbt_live.data.metrics["test_cm_tn"]), 23685)

        # Non-selected models MUST NOT have invented test_* metrics
        for non_sel_id in (lr_run["run_id"], rf_run["run_id"]):
            r_live = client.get_run(non_sel_id)
            self.assertFalse(any(k.startswith("test_") for k in r_live.data.metrics))

        # Verify artifacts logged on server
        arts = [a.path for a in client.list_artifacts(gbt_run["run_id"])]
        self.assertIn("spark_model", arts)
        self.assertIn("b7_reports", arts)
        self.assertIn("analysis", arts)

        # Verify model version is NOT auto-promoted to Production
        mv = client.get_model_version(self.mf_cfg.registered_model_name, reg1["version"])
        self.assertNotEqual(str(mv.current_stage).lower(), "production")
        self.assertEqual(mv.tags.get("ticket"), "B7")

        # Run 2: strict idempotence (zero duplicate runs, zero duplicate versions)
        track2 = register_historical_b7_runs(self.mf_cfg)
        self.assertTrue(all(r["already_existed"] for r in track2["runs"]))
        reg2 = register_historical_b7_gbt_model(self.spark, self.mf_cfg, gbt_run["run_id"])
        self.assertTrue(reg2["already_existed"])
        self.assertEqual(reg2["version"], reg1["version"])

        # Original B7 artifacts strictly unmodified
        self.assertEqual(_sha256(self.mf_cfg.b7_summary_path), summary_sha_before)
        self.assertEqual(_sha256(self.mf_cfg.b7_metadata_path), meta_sha_before)

    def test_03_registered_model_loads_and_matches_b7_exactly(self) -> None:
        raw = load_ml_dataframe(self.spark, SPARK_ML_PARQUET, source_format="parquet")
        splits, _ = prepare_ml_splits(raw, self.ml_cfg)
        sample = splits["test"].orderBy(F.col("session_id_hash").asc()).limit(5000)

        ver = verify_registered_model_equivalence(
            spark=self.spark,
            config=self.mf_cfg,
            sample_df=sample,
            prob_atol=1e-9,
        )
        self.assertTrue(ver["equivalent"], ver)
        self.assertEqual(ver["rows_b7"], 5000)
        self.assertEqual(ver["rows_mlflow"], 5000)
        self.assertEqual(ver["class_mismatches"], 0)
        self.assertLessEqual(ver["max_abs_probability_diff"], 1e-9)
        self.assertTrue(ver["same_confusion_matrix"])


if __name__ == "__main__":
    unittest.main()
