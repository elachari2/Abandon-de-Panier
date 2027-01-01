"""Unit tests for MLflow Tracking & Model Registry integration (Ticket B8).

Tests isolated logic, error handling, strict no-invented-metrics guarantee,
compatibility guards, idempotence, Parcours B, and B7 artifact immutability
without writing to the production MLflow server.
"""

from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from ml.config import ML_FEATURE_COLUMNS, MLConfig, ModelHyperparams
from ml.mlflow_config import (
    MLflowConfig,
    MLflowConnectionError,
    ModelCompatibilityError,
    check_tracking_server,
)
from ml.mlflow_registry import load_registered_spark_model
from ml.mlflow_tracking import (
    build_safe_run_params,
    extract_partition_metrics,
    register_historical_b7_runs,
)
from ml.pipeline import SparkMLPipelineRunner
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session
from tests.test_b7_data_validation import make_synthetic_ml_df


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _sample_summary_and_meta(tmp: Path) -> tuple[Path, Path]:
    summary = {
        "spark_version": "3.5.3",
        "validation": {
            "is_valid": True,
            "errors": [],
            "stats": {
                "splits": {
                    "train": {"rows": 100, "positive_rate": 0.5},
                    "validation": {"rows": 50, "positive_rate": 0.5},
                    "test": {"rows": 50, "positive_rate": 0.5},
                }
            },
        },
        "preparation": {
            "rows_before_filtering": 210,
            "multi_user_sessions_excluded": 2,
            "right_censor_margin_excluded": 8,
            "rows_after_filtering": 200,
        },
        "training": {
            "selected_model_name": "gbt_classifier",
            "selected_model_family": "GBTClassifier",
            "selected_model_params": {"maxIter": 40, "maxDepth": 5, "stepSize": 0.1, "seed": 42},
            "model_comparisons": [
                {
                    "name": "logistic_regression",
                    "family": "LogisticRegression",
                    "params": {"maxIter": 100, "regParam": 0.01, "elasticNetParam": 0.0},
                    "uses_scaler": True,
                    "uses_imputer": False,
                    "train_time_seconds": 1.2,
                    "train_metrics": {"accuracy": 0.54, "roc_auc": 0.55},
                    "validation_metrics": {"accuracy": 0.53, "roc_auc": 0.54, "pr_auc": None},
                    "train_minus_val_roc_auc": 0.01,
                    "feature_importance": {"model_type": "LogisticRegressionModel", "features": []},
                },
                {
                    "name": "random_forest",
                    "family": "RandomForestClassifier",
                    "params": {"numTrees": 60, "maxDepth": 8, "seed": 42},
                    "uses_scaler": False,
                    "uses_imputer": False,
                    "train_time_seconds": 2.5,
                    "train_metrics": {"accuracy": 0.58, "roc_auc": 0.61},
                    "validation_metrics": {"accuracy": 0.58, "roc_auc": 0.60},
                    "train_minus_val_roc_auc": 0.01,
                },
                {
                    "name": "gbt_classifier",
                    "family": "GBTClassifier",
                    "params": {"maxIter": 40, "maxDepth": 5, "stepSize": 0.1, "seed": 42},
                    "uses_scaler": False,
                    "uses_imputer": False,
                    "train_time_seconds": 2.0,
                    "train_metrics": {"accuracy": 0.59, "roc_auc": 0.62},
                    "validation_metrics": {
                        "accuracy": 0.576,
                        "precision": 0.575,
                        "recall": 0.543,
                        "f1_score": 0.558,
                        "roc_auc": 0.605,
                        "pr_auc": 0.591,
                        "confusion_matrix": {"tp": 30, "fp": 20, "tn": 35, "fn": 25},
                    },
                    "train_minus_val_roc_auc": 0.015,
                },
            ],
            "test_metrics": {
                "accuracy": 0.577,
                "precision": 0.623,
                "recall": 0.502,
                "f1_score": 0.556,
                "roc_auc": 0.613,
                "pr_auc": 0.633,
                "confusion_matrix": {"tp": 20, "fp": 12, "tn": 24, "fn": 20},
            },
            "validation_threshold_analysis": [{"threshold": 0.5, "f1_score": 0.558}],
        },
    }
    meta = {
        "spark_version": "3.5.3",
        "saved_at_utc": "2026-12-30T02:41:33+00:00",
        "selected_model_name": "gbt_classifier",
        "features": list(ML_FEATURE_COLUMNS),
    }
    reports = tmp / "models" / "spark_mllib" / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    s_path = reports / "b7_training_summary.json"
    m_path = tmp / "models" / "spark_mllib" / "best_pipeline_model_metadata.json"
    s_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    m_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return s_path, m_path


class TestB8MLflowUnit(unittest.TestCase):
    """Covers isolated MLflow unit tests, guards, idempotence, and Parcours B."""

    # 1. Connection error handling (unreachable server)
    def test_01_connection_error_raised_cleanly(self) -> None:
        with self.assertRaises(MLflowConnectionError):
            check_tracking_server("http://127.0.0.1:59999", timeout=1)

    # 2. Missing metrics MUST NEVER be invented or defaulted to 0.0
    def test_02_missing_metrics_never_invented(self) -> None:
        m = extract_partition_metrics("val", {"accuracy": 0.55, "roc_auc": None})
        self.assertEqual(m, {"val_accuracy": 0.55})
        self.assertNotIn("val_roc_auc", m)
        self.assertNotIn("val_pr_auc", m)
        self.assertNotIn("val_cm_tp", m)
        self.assertEqual(extract_partition_metrics("test", None), {})

    # 3. Parameters contain zero PII and include exact 9 A3 features
    def test_03_safe_params_contain_no_pii(self) -> None:
        comp = {
            "name": "gbt_classifier",
            "family": "GBTClassifier",
            "params": {"maxIter": 40, "maxDepth": 5, "stepSize": 0.1, "seed": 42},
        }
        params = build_safe_run_params(comp, {"spark_version": "3.5.3"}, threshold=0.5)
        self.assertEqual(params["features"], ",".join(ML_FEATURE_COLUMNS))
        self.assertEqual(params["classification_threshold"], "0.5")
        self.assertEqual(params["horizon_seconds"], "7200")
        for forbidden in ("user_id", "user_session", "password", "secret"):
            self.assertFalse(any(forbidden in k.lower() for k in params))

    # 4. Historical registration (Parcours A) on isolated SQLite store:
    #    no invented test metrics on LR/RF, exact idempotence, B7 files unchanged!
    def test_04_historical_backfill_idempotence_and_immutability(self) -> None:
        import mlflow
        from mlflow.tracking import MlflowClient

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            s_path, m_path = _sample_summary_and_meta(root)
            s_hash_before = _sha256_file(s_path)
            m_hash_before = _sha256_file(m_path)

            db_uri = f"sqlite:///{(root / 'mlflow_unit.db').as_posix()}"
            MlflowClient(tracking_uri=db_uri).create_experiment(
                name="unit_b8_hist",
                artifact_location=(root / "unit_artifacts_hist").as_uri(),
            )
            cfg = MLflowConfig(
                tracking_uri=db_uri,
                experiment_name="unit_b8_hist",
                registered_model_name="unit_panier_gbt",
                lakehouse_root=root,
            )

            res1 = register_historical_b7_runs(cfg)
            self.assertEqual(len(res1["runs"]), 3)
            self.assertTrue(all(not r["already_existed"] for r in res1["runs"]))

            # Verify LR has NO invented test_* metrics and NO invented val_pr_auc (was None)
            client = MlflowClient(tracking_uri=db_uri)
            lr_run = client.get_run(next(r["run_id"] for r in res1["runs"] if r["model_name"] == "logistic_regression"))
            self.assertFalse(any(k.startswith("test_") for k in lr_run.data.metrics))
            self.assertNotIn("val_pr_auc", lr_run.data.metrics)

            # Verify GBT HAS real test_* metrics
            gbt_run = client.get_run(next(r["run_id"] for r in res1["runs"] if r["model_name"] == "gbt_classifier"))
            self.assertAlmostEqual(gbt_run.data.metrics["test_roc_auc"], 0.613)
            self.assertAlmostEqual(gbt_run.data.metrics["val_roc_auc"], 0.605)

            # Second run MUST be strictly idempotent (zero duplicate runs!)
            res2 = register_historical_b7_runs(cfg)
            self.assertTrue(all(r["already_existed"] for r in res2["runs"]))
            self.assertEqual(
                [r["run_id"] for r in res1["runs"]],
                [r["run_id"] for r in res2["runs"]],
            )
            all_runs = client.search_runs(experiment_ids=[res1["experiment_id"]])
            self.assertEqual(len(all_runs), 3)

            # B7 source files strictly untouched
            self.assertEqual(_sha256_file(s_path), s_hash_before)
            self.assertEqual(_sha256_file(m_path), m_hash_before)
            mlflow.set_tracking_uri("")

    # 5. Incompatible model (Spark version or feature schema mismatch) rejected explicitly
    def test_05_incompatible_model_refused(self) -> None:
        fake_spark = MagicMock()
        fake_spark.version = "3.5.3"
        fake_mv_spark = MagicMock()
        fake_mv_spark.version = "1"
        fake_mv_spark.tags = {"spark_version": "4.0.0", "features": ",".join(ML_FEATURE_COLUMNS)}

        fake_client = MagicMock()
        fake_client.get_model_version.return_value = fake_mv_spark

        cfg = MLflowConfig(tracking_uri="http://mock:5000")
        with patch("ml.mlflow_registry.create_mlflow_client", return_value=fake_client):
            with self.assertRaises(ModelCompatibilityError):
                load_registered_spark_model(fake_spark, cfg, version="1")

        # Feature schema mismatch
        fake_mv_feat = MagicMock()
        fake_mv_feat.version = "2"
        fake_mv_feat.tags = {"spark_version": "3.5.3", "features": "view_count,wrong_feature"}
        fake_client.get_model_version.return_value = fake_mv_feat
        with patch("ml.mlflow_registry.create_mlflow_client", return_value=fake_client):
            with self.assertRaises(ModelCompatibilityError):
                load_registered_spark_model(fake_spark, cfg, version="2")

    # 6. MLflow failure during Parcours B does NOT corrupt saved B7 model
    def test_06_mlflow_error_does_not_corrupt_saved_model_and_parcours_b(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            spark = build_delta_spark_session(
                DeltaLakeConfig(app_name="b8-unit-pb", lakehouse_root=root, shuffle_partitions=2, log_level="ERROR"),
                with_kafka=False,
            )
            try:
                ds_path = root / "synth_delta"
                make_synthetic_ml_df(spark, n_per_split=24).write.format("delta").save(str(ds_path))
                hp = ModelHyperparams(
                    lr_max_iter=10,
                    rf_num_trees=5,
                    rf_max_depth=3,
                    rf_min_instances_per_node=1,
                    gbt_max_iter=5,
                    gbt_max_depth=3,
                    gbt_min_instances_per_node=1,
                    seed=42,
                )
                ml_cfg = MLConfig(lakehouse_root=root, min_rows_per_split=15, hyperparams=hp)
                runner = SparkMLPipelineRunner(ml_cfg, spark=spark)

                # Case A: Bad MLflow URI fails AFTER model saved, leaving saved model intact!
                bad_mf = MLflowConfig(tracking_uri="http://127.0.0.1:59999", request_timeout_seconds=1)
                with self.assertRaises(MLflowConnectionError):
                    runner.run_training(
                        source_path=ds_path,
                        source_format="delta",
                        save_model=True,
                        log_to_mlflow=True,
                        mlflow_config=bad_mf,
                    )
                self.assertTrue(ml_cfg.best_model_dir.is_dir())
                self.assertTrue((ml_cfg.best_model_dir / "metadata").is_dir())

                # Case B: Valid local SQLite MLflow URI logs Parcours B runs cleanly!
                from mlflow.tracking import MlflowClient

                pb_uri = f"sqlite:///{(root / 'pb.db').as_posix()}"
                MlflowClient(tracking_uri=pb_uri).create_experiment(
                    name="unit_parcours_b",
                    artifact_location=(root / "unit_artifacts_pb").as_uri(),
                )
                good_mf = MLflowConfig(
                    tracking_uri=pb_uri,
                    experiment_name="unit_parcours_b",
                    registered_model_name="unit_pb_model",
                    lakehouse_root=root,
                    dfs_tmpdir=str(root / "dfs_tmp"),
                )
                res = runner.run_training(
                    source_path=ds_path,
                    source_format="delta",
                    save_model=False,
                    log_to_mlflow=True,
                    register_in_mlflow=True,
                    mlflow_config=good_mf,
                )
                self.assertEqual(len(res["mlflow"]["runs"]), 3)
                self.assertEqual(res["mlflow"]["registered_model"]["version"], "1")
            finally:
                spark.stop()


if __name__ == "__main__":
    unittest.main()
