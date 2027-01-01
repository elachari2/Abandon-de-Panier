"""Unit tests for Apache Airflow DAGs, dependencies, pools & resilience (Ticket B9).

Runs inside `panier-abandon-airflow` without touching Kafka, Delta Lake, or MLflow.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from airflow.dag_processing.dagbag import DagBag

from orchestration.utils.config import EXPECTED_A3_FEATURES, sanitize_payload
from orchestration.utils.service_checks import (
    ServiceUnavailableError,
    check_debezium_connector,
    check_kafka_metadata,
    check_mlflow_registry_model,
    check_spark_container_status,
)
from orchestration.utils.spark_executor import (
    SparkExecutionError,
    extract_json_from_output,
    write_execution_report,
)

DAGS_FOLDER = "/opt/airflow/dags"
EXPECTED_B9_DAGS = (
    "panier_abandon_bronze_pipeline",
    "panier_abandon_silver_pipeline",
    "panier_abandon_gold_pipeline",
    "panier_abandon_ml_pipeline",
    "panier_abandon_global_pipeline",
)


class TestB9AirflowUnit(unittest.TestCase):
    """Validates B9 DAG structure, acyclic graphs, concurrency pools, safety & resilience."""

    dagbag: DagBag

    @classmethod
    def setUpClass(cls) -> None:
        cls.dagbag = DagBag(dag_folder=DAGS_FOLDER)

    # 5-11: Zero import errors & all 5 B9 DAGs loaded
    def test_01_dagbag_zero_import_errors_and_all_five_b9_dags_loaded(self) -> None:
        self.assertEqual(self.dagbag.import_errors, {}, f"DAG import errors: {self.dagbag.import_errors}")
        for dag_id in EXPECTED_B9_DAGS:
            self.assertIn(dag_id, self.dagbag.dags, f"Missing expected B9 DAG: {dag_id}")
        # Legacy DAG also must have schedule=None (never auto-scheduled)
        if "panier_abandon_batch_pipeline" in self.dagbag.dags:
            self.assertIsNone(self.dagbag.dags["panier_abandon_batch_pipeline"].schedule)

    # 14-15: No automatic massive scheduling, valid retries & timeouts
    def test_02_no_automatic_massive_schedule_and_retry_policies(self) -> None:
        for dag_id in EXPECTED_B9_DAGS:
            dag = self.dagbag.dags[dag_id]
            self.assertIsNone(dag.schedule, f"{dag_id} must have schedule=None during validation")
            self.assertFalse(dag.catchup, f"{dag_id} must have catchup=False")
            self.assertEqual(dag.max_active_runs, 1, f"{dag_id} must have max_active_runs=1")
            for task in dag.tasks:
                self.assertGreaterEqual(task.retries, 1, f"{dag_id}.{task.task_id} retries < 1")
                self.assertIsNotNone(task.retry_delay, f"{dag_id}.{task.task_id} missing retry_delay")
                self.assertIsNotNone(task.execution_timeout, f"{dag_id}.{task.task_id} missing execution_timeout")

    # 12-13: Task dependencies & acyclic graph check across all 5 DAGs
    def test_03_dependencies_and_no_circular_dependencies(self) -> None:
        for dag_id in EXPECTED_B9_DAGS:
            dag = self.dagbag.dags[dag_id]
            # Airflow topological_sort raises AirflowException if any cycle exists
            topo = [t.task_id for t in dag.topological_sort()]
            self.assertEqual(len(topo), len(dag.tasks))

        # Verify Bronze graph
        bronze = self.dagbag.dags["panier_abandon_bronze_pipeline"]
        for upstream in ("check_kafka_and_topics", "check_debezium_cdc", "check_spark_and_streams"):
            self.assertIn("verify_b3_b4_checkpoints", bronze.get_task(upstream).downstream_task_ids)
        self.assertIn("inspect_bronze_delta_tables", bronze.get_task("verify_b3_b4_checkpoints").downstream_task_ids)
        self.assertIn("publish_bronze_status_report", bronze.get_task("inspect_bronze_delta_tables").downstream_task_ids)

        # Verify Silver graph
        silver = self.dagbag.dags["panier_abandon_silver_pipeline"]
        self.assertEqual(
            [t.task_id for t in silver.topological_sort()],
            [
                "verify_bronze_inputs_and_schemas",
                "run_silver_transformations_and_hmac",
                "validate_silver_privacy_and_integrity",
                "publish_silver_status_report",
            ],
        )

        # Verify Gold graph
        gold = self.dagbag.dags["panier_abandon_gold_pipeline"]
        self.assertEqual(
            [t.task_id for t in gold.topological_sort()],
            [
                "verify_silver_inputs",
                "run_gold_aggregations_and_ge",
                "validate_gold_tables_and_quality",
                "publish_gold_quality_report",
            ],
        )

        # Verify ML graph
        ml_dag = self.dagbag.dags["panier_abandon_ml_pipeline"]
        for upstream in (
            "verify_ml_dataset_and_a3_features",
            "verify_b7_mllib_model_artifacts",
            "verify_mlflow_registry_model_v1",
        ):
            self.assertIn("publish_ml_control_report", ml_dag.get_task(upstream).downstream_task_ids)

        # Verify Global graph: strictly Bronze -> Silver -> Gold -> ML -> Summary
        glob = self.dagbag.dags["panier_abandon_global_pipeline"]
        self.assertEqual(
            [t.task_id for t in glob.topological_sort()],
            [
                "trigger_bronze_pipeline",
                "trigger_silver_pipeline",
                "trigger_gold_pipeline",
                "trigger_ml_pipeline",
                "publish_global_summary",
            ],
        )

    # Spark concurrency pool protection (no concurrent Silver/Gold writes, no deadlock on Global)
    def test_04_spark_lakehouse_pool_protects_delta_writes_without_deadlock(self) -> None:
        silver = self.dagbag.dags["panier_abandon_silver_pipeline"]
        gold = self.dagbag.dags["panier_abandon_gold_pipeline"]
        self.assertEqual(silver.get_task("run_silver_transformations_and_hmac").pool, "spark_lakehouse_pool")
        self.assertEqual(gold.get_task("run_gold_aggregations_and_ge").pool, "spark_lakehouse_pool")

        # Global trigger tasks must NOT occupy spark_lakehouse_pool (avoids child-DAG slot deadlock)
        glob = self.dagbag.dags["panier_abandon_global_pipeline"]
        for t in glob.tasks:
            self.assertNotEqual(t.pool, "spark_lakehouse_pool")

    # Failure propagation gate in Global DAG
    def test_05_global_dag_blocks_downstream_on_failure(self) -> None:
        glob = self.dagbag.dags["panier_abandon_global_pipeline"]
        expected_targets = {
            "trigger_bronze_pipeline": "panier_abandon_bronze_pipeline",
            "trigger_silver_pipeline": "panier_abandon_silver_pipeline",
            "trigger_gold_pipeline": "panier_abandon_gold_pipeline",
            "trigger_ml_pipeline": "panier_abandon_ml_pipeline",
        }
        for tid, target_dag in expected_targets.items():
            op = glob.get_task(tid)
            self.assertEqual(op.trigger_dag_id, target_dag)
            self.assertTrue(op.wait_for_completion)
            self.assertIn("success", op.allowed_states)
            self.assertIn("failed", op.failed_states)

    # 23-24: Resilience against unavailable services & failed Spark commands
    def test_06_service_unavailable_and_spark_error_handling(self) -> None:
        with self.assertRaises(ServiceUnavailableError):
            check_kafka_metadata("127.0.0.1:59991", ["ecommerce.raw.events"], timeout_ms=500)

        with self.assertRaises(ServiceUnavailableError):
            check_debezium_connector("http://127.0.0.1:59992", "postgres-products-cdc", timeout=1)

        with self.assertRaises(ServiceUnavailableError):
            check_mlflow_registry_model(
                "http://127.0.0.1:59993",
                "panier_abandon_spark_mllib_b7",
                "panier_abandon_gbt",
                timeout=1,
            )

        with patch("docker.from_env") as mock_docker:
            mock_docker.return_value.containers.get.side_effect = RuntimeError("not found")
            with self.assertRaises(ServiceUnavailableError):
                check_spark_container_status("missing-spark-container")

        with self.assertRaises(SparkExecutionError):
            extract_json_from_output("not json at all")

        parsed = extract_json_from_output("26/12/30 WARN Spark noise\n{\"ok\": true, \"rows\": 5}")
        self.assertEqual(parsed, {"ok": True, "rows": 5})

    # PII & secret sanitization + compact structured execution reports + idempotence
    def test_07_sanitization_and_idempotent_reports(self) -> None:
        dirty = {
            "postgres_password": "super-secret-value",
            "hmac_key": "abc123",
            "user_id": 123456,
            "user_session": "raw-session-uuid",
            "user_id_hash": "a1b2c3d4",
            "session_id_hash": "e5f6g7h8",
            "row_count": 505,
        }
        clean = sanitize_payload(dirty)
        self.assertEqual(clean["postgres_password"], "[REDACTED]")
        self.assertEqual(clean["hmac_key"], "[REDACTED]")
        self.assertEqual(clean["user_id"], "[REDACTED]")
        self.assertEqual(clean["user_session"], "[REDACTED]")
        self.assertEqual(clean["user_id_hash"], "a1b2c3d4")
        self.assertEqual(clean["session_id_hash"], "e5f6g7h8")
        self.assertEqual(clean["row_count"], 505)

        with tempfile.TemporaryDirectory() as td:
            c1 = write_execution_report(td, "panier_abandon_test", "manual__1", "silver", "SUCCESS", dirty)
            c2 = write_execution_report(td, "panier_abandon_test", "manual__1", "silver", "SUCCESS", dirty)
            self.assertEqual(c1["report_path"], c2["report_path"])
            self.assertLess(len(json.dumps(c1)), 1024)
            saved = json.loads(Path(c1["report_path"]).read_text(encoding="utf-8"))
            self.assertEqual(saved["summary"]["postgres_password"], "[REDACTED]")
            self.assertEqual(saved["summary"]["user_id"], "[REDACTED]")
            self.assertEqual(len(EXPECTED_A3_FEATURES), 9)


if __name__ == "__main__":
    unittest.main()
