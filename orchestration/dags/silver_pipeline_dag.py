"""DAG 2 — Silver Lakehouse Pipeline (Ticket B9).

Orchestrates the existing B5 Silver Delta module (`python3 -m streaming.lakehouse.silver`)
serialized via `spark_lakehouse_pool` (`slots=1`) to prevent concurrent Delta writes.
Reuses existing HMAC-SHA256 pseudonymization and Great Expectations validations.
Never logs raw personal identifiers.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from orchestration.utils.config import OrchestrationConfig
from orchestration.utils.spark_executor import run_spark_cli, write_execution_report

DAG_ID = "panier_abandon_silver_pipeline"

DEFAULT_ARGS = {
    "owner": "panier-abandon",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=15),
}

REQUIRED_BRONZE_EVENT_COLS = {"event_time", "event_type", "product_id", "price", "user_id", "user_session"}
REQUIRED_BRONZE_CDC_COLS = {"op", "after", "ts_ms", "is_tombstone", "record_status"}


def task_verify_bronze_inputs(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=["python3", "-m", "streaming.lakehouse", "status", "--limit", "1"],
        timeout_seconds=180,
    )
    tables = res["payload"]
    ev = tables.get("bronze_events") or {}
    cdc = tables.get("bronze_products_cdc") or {}
    if not ev.get("exists") or int(ev.get("row_count", 0)) <= 0:
        raise RuntimeError("Bronze input `bronze_events` missing or empty.")
    if not cdc.get("exists") or int(cdc.get("row_count", 0)) <= 0:
        raise RuntimeError("Bronze input `bronze_products_cdc` missing or empty.")

    ev_cols = set(ev.get("columns") or [])
    cdc_cols = set(cdc.get("columns") or [])
    if ev_cols and not REQUIRED_BRONZE_EVENT_COLS.issubset(ev_cols):
        raise RuntimeError(f"Missing required bronze_events columns: {REQUIRED_BRONZE_EVENT_COLS - ev_cols}")
    if cdc_cols and not REQUIRED_BRONZE_CDC_COLS.issubset(cdc_cols):
        raise RuntimeError(f"Missing required bronze_products_cdc columns: {REQUIRED_BRONZE_CDC_COLS - cdc_cols}")

    return {
        "bronze_events_rows": int(ev["row_count"]),
        "bronze_products_cdc_rows": int(cdc["row_count"]),
        "duration_seconds": res["duration_seconds"],
    }


def task_run_silver_transformations(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=["python3", "-m", "streaming.lakehouse.silver", "run"],
        timeout_seconds=300,
    )
    payload = res["payload"]
    quality = payload.get("quality") or {}
    failed_suites = [name for name, q in quality.items() if not q.get("success")]
    if failed_suites:
        raise RuntimeError(f"Silver Great Expectations failed for: {failed_suites}")

    return {
        "duration_seconds": res["duration_seconds"],
        "events_valid_count": (payload.get("events") or {}).get("valid_rows"),
        "events_quarantine_count": (payload.get("events") or {}).get("quarantined_rows"),
        "sessions_count": (payload.get("sessions") or {}).get("total_sessions"),
        "quality_suites_passed": len(quality),
    }


def task_validate_silver_privacy_and_quality(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=["python3", "-m", "orchestration.utils.spark_readonly_checks", "silver-integrity"],
        timeout_seconds=180,
    )
    payload = res["payload"]
    if not payload.get("passed"):
        raise RuntimeError(f"Silver privacy/coherence/quality audit failed: {payload}")
    return payload


def task_publish_silver_status(**context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    ti = context["ti"]
    summary = {
        "bronze_inputs": ti.xcom_pull(task_ids="verify_bronze_inputs_and_schemas"),
        "silver_build": ti.xcom_pull(task_ids="run_silver_transformations_and_hmac"),
        "silver_integrity": ti.xcom_pull(task_ids="validate_silver_privacy_and_integrity"),
    }
    return write_execution_report(
        reports_dir=cfg.reports_dir,
        dag_id=DAG_ID,
        run_id=str(context["run_id"]),
        layer="silver",
        status="SUCCESS",
        summary=summary,
    )


_CFG = OrchestrationConfig.load(use_airflow_connections=False)

with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Orchestrate idempotent B5 Silver Delta transformations, HMAC-SHA256 pseudonymization & GE checks",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["panier-abandon", "b9", "silver", "hmac", "quality"],
) as dag:
    t_bronze_check = PythonOperator(
        task_id="verify_bronze_inputs_and_schemas",
        python_callable=task_verify_bronze_inputs,
        pool=_CFG.spark_pool,
    )
    t_silver_run = PythonOperator(
        task_id="run_silver_transformations_and_hmac",
        python_callable=task_run_silver_transformations,
        pool=_CFG.spark_pool,
    )
    t_silver_audit = PythonOperator(
        task_id="validate_silver_privacy_and_integrity",
        python_callable=task_validate_silver_privacy_and_quality,
        pool=_CFG.spark_pool,
    )
    t_report = PythonOperator(
        task_id="publish_silver_status_report",
        python_callable=task_publish_silver_status,
    )

    t_bronze_check >> t_silver_run >> t_silver_audit >> t_report
