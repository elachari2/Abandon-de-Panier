"""DAG 4 — Machine Learning Governance & Control Pipeline (Ticket B9).

Strictly read-only monitoring of the validated ML dataset (A2/A3, 9 causal features),
the persisted B7 Spark MLlib model (`best_pipeline_model`), and the MLflow Model
Registry version `models:/panier_abandon_gbt/1`.
NEVER retrains models, NEVER re-evaluates the Test set, NEVER alters threshold,
and NEVER creates unauthorized MLflow Runs or Model Registry versions.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from orchestration.utils.config import OrchestrationConfig
from orchestration.utils.service_checks import check_mlflow_registry_model
from orchestration.utils.spark_executor import run_spark_cli, write_execution_report

DAG_ID = "panier_abandon_ml_pipeline"

DEFAULT_ARGS = {
    "owner": "panier-abandon",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
}


def task_verify_ml_dataset_and_features(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=[
            "python3",
            "-m",
            "orchestration.utils.spark_readonly_checks",
            "ml-dataset",
            "--dataset-path",
            cfg.ml_dataset_path,
        ],
        timeout_seconds=180,
    )
    payload = res["payload"]
    if not payload.get("is_valid") or not payload.get("all_9_a3_features_present"):
        raise RuntimeError(f"ML dataset A2/A3 validation failed: {payload}")
    stats = payload.get("stats") or {}
    return {
        "duration_seconds": res["duration_seconds"],
        "path": payload.get("path"),
        "size_bytes": payload.get("size_bytes"),
        "is_valid": True,
        "features_present_count": payload.get("features_present_count"),
        "splits": stats.get("splits", {}),
    }


def task_verify_b7_mllib_model(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=[
            "python3",
            "-m",
            "orchestration.utils.spark_readonly_checks",
            "b7-model",
            "--lakehouse-root",
            cfg.lakehouse_root,
        ],
        timeout_seconds=60,
    )
    payload = res["payload"]
    if not payload.get("valid"):
        raise RuntimeError(f"B7 Spark MLlib model check failed: {payload}")
    return payload


def task_verify_mlflow_registry_v1(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    return check_mlflow_registry_model(
        tracking_uri=cfg.mlflow_tracking_uri,
        experiment_name=cfg.mlflow_experiment_name,
        model_name=cfg.mlflow_registered_model_name,
        expected_version=cfg.mlflow_expected_version,
    )


def task_publish_ml_control_report(**context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    ti = context["ti"]
    summary = {
        "ml_dataset": ti.xcom_pull(task_ids="verify_ml_dataset_and_a3_features"),
        "b7_model": ti.xcom_pull(task_ids="verify_b7_mllib_model_artifacts"),
        "mlflow_registry": ti.xcom_pull(task_ids="verify_mlflow_registry_model_v1"),
        "retraining_performed": False,
        "test_set_reevaluated": False,
    }
    return write_execution_report(
        reports_dir=cfg.reports_dir,
        dag_id=DAG_ID,
        run_id=str(context["run_id"]),
        layer="machine_learning",
        status="SUCCESS",
        summary=summary,
    )


_CFG = OrchestrationConfig.load(use_airflow_connections=False)

with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Control A2/A3 ML dataset, B7 Spark MLlib model & MLflow Registry v1 (read-only, zero retraining)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["panier-abandon", "b9", "ml", "mlflow", "governance"],
) as dag:
    t_dataset = PythonOperator(
        task_id="verify_ml_dataset_and_a3_features",
        python_callable=task_verify_ml_dataset_and_features,
        pool=_CFG.spark_pool,
    )
    t_b7 = PythonOperator(
        task_id="verify_b7_mllib_model_artifacts",
        python_callable=task_verify_b7_mllib_model,
        pool=_CFG.spark_pool,
    )
    t_mlflow = PythonOperator(
        task_id="verify_mlflow_registry_model_v1",
        python_callable=task_verify_mlflow_registry_v1,
    )
    t_report = PythonOperator(
        task_id="publish_ml_control_report",
        python_callable=task_publish_ml_control_report,
    )

    [t_dataset, t_b7, t_mlflow] >> t_report
