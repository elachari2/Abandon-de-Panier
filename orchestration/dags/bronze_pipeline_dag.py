"""DAG 1 — Bronze Pipeline Supervision & Control (Ticket B9).

Strictly observes Kafka, Debezium CDC, Spark container health, B3/B4 checkpoints,
and Delta Bronze tables (`bronze_events`, `bronze_products_cdc`).
NEVER launches concurrent Kafka consumers, NEVER modifies Kafka offsets, and
NEVER alters B3 or B4 checkpoints.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from orchestration.utils.config import OrchestrationConfig
from orchestration.utils.service_checks import (
    check_debezium_connector,
    check_kafka_metadata,
    check_spark_container_status,
)
from orchestration.utils.spark_executor import run_spark_cli, write_execution_report

DAG_ID = "panier_abandon_bronze_pipeline"

DEFAULT_ARGS = {
    "owner": "panier-abandon",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
}


def task_check_kafka_and_topics(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    return check_kafka_metadata(cfg.kafka_bootstrap_servers, cfg.required_kafka_topics)


def task_check_debezium_cdc(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    return check_debezium_connector(cfg.debezium_connect_url, cfg.debezium_connector_name)


def task_check_spark_and_streams(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    return check_spark_container_status(cfg.spark_container_name)


def task_verify_b3_b4_checkpoints(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=[
            "python3",
            "-m",
            "orchestration.utils.spark_readonly_checks",
            "checkpoints",
            "--project-root",
            cfg.project_root,
            "--lakehouse-root",
            cfg.lakehouse_root,
        ],
        timeout_seconds=60,
    )
    payload = res["payload"]
    if not payload.get("all_checkpoints_intact"):
        raise RuntimeError(f"B3/B4 checkpoints check failed: {payload}")
    return payload


def task_inspect_bronze_delta_tables(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=["python3", "-m", "streaming.lakehouse", "status", "--limit", "2"],
        timeout_seconds=180,
    )
    tables = res["payload"]
    events_info = tables.get("bronze_events") or {}
    cdc_info = tables.get("bronze_products_cdc") or {}
    if not events_info.get("exists") or int(events_info.get("row_count", 0)) <= 0:
        raise RuntimeError(f"bronze_events table missing or empty: {events_info}")
    if not cdc_info.get("exists") or int(cdc_info.get("row_count", 0)) <= 0:
        raise RuntimeError(f"bronze_products_cdc table missing or empty: {cdc_info}")

    return {
        "duration_seconds": res["duration_seconds"],
        "bronze_events": {
            "exists": True,
            "row_count": int(events_info["row_count"]),
            "status_counts": events_info.get("status_counts", {}),
        },
        "bronze_products_cdc": {
            "exists": True,
            "row_count": int(cdc_info["row_count"]),
            "status_counts": cdc_info.get("status_counts", {}),
        },
    }


def task_publish_bronze_status(**context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    ti = context["ti"]
    summary = {
        "kafka": ti.xcom_pull(task_ids="check_kafka_and_topics"),
        "debezium": ti.xcom_pull(task_ids="check_debezium_cdc"),
        "spark": ti.xcom_pull(task_ids="check_spark_and_streams"),
        "checkpoints": ti.xcom_pull(task_ids="verify_b3_b4_checkpoints"),
        "bronze_tables": ti.xcom_pull(task_ids="inspect_bronze_delta_tables"),
        "observation_only_mode": True,
    }
    return write_execution_report(
        reports_dir=cfg.reports_dir,
        dag_id=DAG_ID,
        run_id=str(context["run_id"]),
        layer="bronze",
        status="SUCCESS",
        summary=summary,
    )


_CFG = OrchestrationConfig.load(use_airflow_connections=False)

with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Supervise Kafka, Debezium CDC, B3/B4 checkpoints, and Delta Bronze tables (read-only)",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["panier-abandon", "b9", "bronze", "kafka", "cdc"],
) as dag:
    t_kafka = PythonOperator(
        task_id="check_kafka_and_topics",
        python_callable=task_check_kafka_and_topics,
    )
    t_debezium = PythonOperator(
        task_id="check_debezium_cdc",
        python_callable=task_check_debezium_cdc,
    )
    t_spark = PythonOperator(
        task_id="check_spark_and_streams",
        python_callable=task_check_spark_and_streams,
    )
    t_checkpoints = PythonOperator(
        task_id="verify_b3_b4_checkpoints",
        python_callable=task_verify_b3_b4_checkpoints,
        pool=_CFG.spark_pool,
    )
    t_bronze = PythonOperator(
        task_id="inspect_bronze_delta_tables",
        python_callable=task_inspect_bronze_delta_tables,
        pool=_CFG.spark_pool,
    )
    t_report = PythonOperator(
        task_id="publish_bronze_status_report",
        python_callable=task_publish_bronze_status,
    )

    [t_kafka, t_debezium, t_spark] >> t_checkpoints >> t_bronze >> t_report
