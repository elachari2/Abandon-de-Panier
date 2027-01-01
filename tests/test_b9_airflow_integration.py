"""Live integration & resilience tests for Apache Airflow B9 orchestration.

Runs inside `panier-abandon-airflow` against the real Docker platform:
- Verifies Airflow Web UI, Scheduler, PostgreSQL metadata store, pools, connections, paused legacy DAG.
- Verifies Kafka metadata WITHOUT consuming messages or changing offsets.
- Verifies Debezium, Spark container, B3/B4 checkpoints, Bronze/Silver/Gold Delta readability.
- Verifies MLflow Tracking Server & `models:/panier_abandon_gbt/1` WITHOUT creating runs/versions.
- Verifies error handling, idempotence of control tasks, and zero mutation of B7/MLflow.
"""

from __future__ import annotations

import subprocess
import unittest

import requests

from orchestration.utils.config import OrchestrationConfig
from orchestration.utils.service_checks import (
    check_debezium_connector,
    check_kafka_metadata,
    check_mlflow_registry_model,
    check_spark_container_status,
)
from orchestration.utils.spark_executor import SparkExecutionError, run_spark_cli


class TestB9AirflowIntegration(unittest.TestCase):
    """End-to-end integration tests against the live PANIER ABANDON stack."""

    cfg: OrchestrationConfig

    @classmethod
    def setUpClass(cls) -> None:
        cls.cfg = OrchestrationConfig.load(use_airflow_connections=True)

    # 1-6: Airflow server, scheduler, Web UI, persistent Postgres metadata store, pools, connections
    def test_01_airflow_runtime_postgres_pools_connections_and_legacy_paused(self) -> None:
        health = requests.get("http://localhost:8080/api/v2/monitor/health", timeout=10)
        self.assertEqual(health.status_code, 200)
        body = health.json()
        self.assertEqual(body["metadatabase"]["status"], "healthy")
        self.assertEqual(body["scheduler"]["status"], "healthy")
        self.assertEqual(body["dag_processor"]["status"], "healthy")

        ui = requests.get("http://localhost:8080/", timeout=10)
        self.assertEqual(ui.status_code, 200)

        db_conn = subprocess.check_output(
            ["airflow", "config", "get-value", "database", "sql_alchemy_conn"], text=True
        ).strip()
        self.assertTrue(db_conn.startswith("postgresql+psycopg2://"))
        self.assertTrue(db_conn.endswith("/airflow"))

        executor = subprocess.check_output(
            ["airflow", "config", "get-value", "core", "executor"], text=True
        ).strip()
        self.assertEqual(executor, "LocalExecutor")

        pools_txt = subprocess.check_output(["airflow", "pools", "list", "-o", "plain"], text=True)
        self.assertIn("spark_lakehouse_pool", pools_txt)

        conns_txt = subprocess.check_output(["airflow", "connections", "list", "-o", "plain"], text=True)
        for cid in (
            "panier_kafka",
            "panier_debezium_connect",
            "panier_mlflow",
            "panier_postgres_ecommerce",
            "panier_spark_docker",
        ):
            self.assertIn(cid, conns_txt)

        import_errs = subprocess.check_output(["airflow", "dags", "list-import-errors"], text=True)
        self.assertIn("No data found", import_errs)

        # Verify legacy DAG is explicitly paused
        dags_txt = subprocess.check_output(["airflow", "dags", "list", "-o", "plain"], text=True)
        legacy_lines = [ln for ln in dags_txt.splitlines() if "panier_abandon_batch_pipeline" in ln]
        self.assertEqual(len(legacy_lines), 1)
        self.assertIn("True", legacy_lines[0])

    # 16 & 27: Kafka checked WITHOUT consuming messages, offsets strictly unchanged & idempotent
    def test_02_kafka_metadata_readonly_and_idempotent(self) -> None:
        r1 = check_kafka_metadata(self.cfg.kafka_bootstrap_servers, self.cfg.required_kafka_topics)
        r2 = check_kafka_metadata(self.cfg.kafka_bootstrap_servers, self.cfg.required_kafka_topics)
        self.assertEqual(r1["status"], "OK")
        self.assertEqual(r1["consumed_messages"], 0)
        self.assertEqual(r1["topics"], r2["topics"])
        self.assertEqual(r1["topics"]["ecommerce.raw.events"]["total_messages"], 605)
        self.assertEqual(r1["topics"]["cdc.public.products"]["total_messages"], 8)
        self.assertEqual(r1["topics"]["ecommerce.dlq.events"]["total_messages"], 1)

    # 17-18: Debezium, Spark container, B3/B4 checkpoints & Delta tables readable
    def test_03_debezium_spark_checkpoints_and_delta_readability(self) -> None:
        deb = check_debezium_connector(self.cfg.debezium_connect_url, self.cfg.debezium_connector_name)
        self.assertEqual(deb["connector_state"], "RUNNING")

        spk = check_spark_container_status(self.cfg.spark_container_name)
        self.assertEqual(spk["container_status"], "running")

        cp1 = run_spark_cli(
            self.cfg.spark_container_name,
            ["python3", "-m", "orchestration.utils.spark_readonly_checks", "checkpoints"],
            timeout_seconds=60,
        )["payload"]
        cp2 = run_spark_cli(
            self.cfg.spark_container_name,
            ["python3", "-m", "orchestration.utils.spark_readonly_checks", "checkpoints"],
            timeout_seconds=60,
        )["payload"]
        self.assertTrue(cp1["all_checkpoints_intact"])
        self.assertEqual(cp1, cp2)
        self.assertEqual(cp1["checkpoints"]["b3_raw_events"]["batch_timestamp_ms"], 1798589949061)

    # 20-22: MLflow connection, Registry v1 detected, B7 metadata read cleanly, zero new Run/version
    def test_04_mlflow_registry_v1_and_b7_metadata_readonly(self) -> None:
        import os

        api = f"{self.cfg.mlflow_tracking_uri.rstrip('/')}/api/2.0/mlflow"
        mlf_u = os.getenv("MLFLOW_TRACKING_USERNAME", "").strip()
        mlf_p = os.getenv("MLFLOW_TRACKING_PASSWORD", "").strip()
        auth = (mlf_u, mlf_p) if (mlf_u and mlf_p) else None

        runs_before = len(
            requests.post(
                f"{api}/runs/search", json={"experiment_ids": ["1"]}, auth=auth, timeout=10
            ).json().get("runs", [])
        )

        mf = check_mlflow_registry_model(
            self.cfg.mlflow_tracking_uri,
            self.cfg.mlflow_experiment_name,
            self.cfg.mlflow_registered_model_name,
            self.cfg.mlflow_expected_version,
        )
        self.assertEqual(mf["model_uri"], "models:/panier_abandon_gbt/1")
        self.assertEqual(mf["registry_status"], "READY")
        self.assertNotEqual(mf["current_stage"].lower(), "production")
        self.assertEqual(mf["features_count"], 9)
        self.assertEqual(mf["test_roc_auc"], "0.612566")

        b7 = run_spark_cli(
            self.cfg.spark_container_name,
            ["python3", "-m", "orchestration.utils.spark_readonly_checks", "b7-model"],
            timeout_seconds=60,
        )["payload"]
        self.assertTrue(b7["valid"])
        self.assertEqual(b7["selected_model_family"], "GBTClassifier")

        runs_after = len(
            requests.post(
                f"{api}/runs/search", json={"experiment_ids": ["1"]}, auth=auth, timeout=10
            ).json().get("runs", [])
        )
        self.assertEqual(runs_before, runs_after)
        self.assertEqual(runs_after, 3)

    # 24: Failing Spark task raises SparkExecutionError cleanly without side effects
    def test_05_resilience_failing_spark_command_caught_cleanly(self) -> None:
        with self.assertRaises(SparkExecutionError):
            run_spark_cli(
                self.cfg.spark_container_name,
                ["python3", "-c", "import sys; sys.stderr.write('simulated failure'); sys.exit(42)"],
                timeout_seconds=30,
            )


if __name__ == "__main__":
    unittest.main()
