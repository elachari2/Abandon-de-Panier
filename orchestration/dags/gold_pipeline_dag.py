"""DAG 3 — Gold Lakehouse Pipeline (Ticket B9).

Orchestrates the existing B6 Gold Delta module (`python3 -m streaming.lakehouse.gold`)
serialized via `spark_lakehouse_pool` (`slots=1`) so Silver and Gold never write
concurrently. Validates `gold_funnel_cube`, `gold_session_features`, `gold_kpi_hourly`,
Great Expectations suites, volumes, and idempotence.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from orchestration.utils.config import OrchestrationConfig
from orchestration.utils.spark_executor import run_spark_cli, write_execution_report

DAG_ID = "panier_abandon_gold_pipeline"

DEFAULT_ARGS = {
    "owner": "panier-abandon",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=15),
}

GOLD_TABLES = ("gold_funnel_cube", "gold_session_features", "gold_kpi_hourly")


def task_verify_silver_inputs(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=["python3", "-m", "streaming.lakehouse.silver", "status"],
        timeout_seconds=180,
    )
    tables = res["payload"]
    for name in ("silver_events", "silver_products", "silver_sessions"):
        info = tables.get(name) or {}
        if not info.get("exists") or int(info.get("row_count", 0)) <= 0:
            raise RuntimeError(f"Silver prerequisite `{name}` missing or empty: {info}")

    return {
        "duration_seconds": res["duration_seconds"],
        "silver_events": int(tables["silver_events"]["row_count"]),
        "silver_products": int(tables["silver_products"]["row_count"]),
        "silver_sessions": int(tables["silver_sessions"]["row_count"]),
    }


def task_run_gold_aggregations(**_context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=["python3", "-m", "streaming.lakehouse.gold", "run"],
        timeout_seconds=300,
    )
    payload = res["payload"]
    quality = payload.get("quality") or {}
    failed = [t for t in GOLD_TABLES if not (quality.get(t) or {}).get("success")]
    if failed:
        raise RuntimeError(f"Gold Great Expectations failed for: {failed}")

    return {
        "duration_seconds": res["duration_seconds"],
        "mode": payload.get("mode"),
        "row_counts": {
            t: int((payload.get(t) or {}).get("persisted_total_rows", 0))
            for t in GOLD_TABLES
        },
        "quality_conformance_pct": {
            t: (quality.get(t) or {}).get("conformance_rate_pct")
            for t in GOLD_TABLES
        },
    }


def task_validate_gold_tables_and_quality(**context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    st_res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=["python3", "-m", "streaming.lakehouse.gold", "status"],
        timeout_seconds=180,
    )
    q_res = run_spark_cli(
        container_name=cfg.spark_container_name,
        argv=["python3", "-m", "streaming.lakehouse.gold", "quality"],
        timeout_seconds=60,
    )

    tables = st_res["payload"]
    quality = q_res["payload"]
    run_info = context["ti"].xcom_pull(task_ids="run_gold_aggregations_and_ge") or {}
    expected_counts = run_info.get("row_counts") or {}

    volumes: dict[str, int] = {}
    periods: dict[str, dict[str, Any]] = {}
    for t in GOLD_TABLES:
        info = tables.get(t) or {}
        if not info.get("exists") or int(info.get("row_count", 0)) <= 0:
            raise RuntimeError(f"Gold table `{t}` missing or empty after run: {info}")
        cnt = int(info["row_count"])
        volumes[t] = cnt
        periods[t] = {
            "min_period_utc": info.get("min_period_utc"),
            "max_period_utc": info.get("max_period_utc"),
        }
        if t in expected_counts and cnt != int(expected_counts[t]):
            raise RuntimeError(
                f"Gold idempotence mismatch on `{t}`: expected {expected_counts[t]}, got {cnt}"
            )
        if not (quality.get(t) or {}).get("success"):
            raise RuntimeError(f"Persisted GE report failed for `{t}`.")

    return {
        "all_gold_tables_valid": True,
        "volumes": volumes,
        "periods": periods,
        "great_expectations": {
            t: {
                "success": bool(quality[t]["success"]),
                "conformance_rate_pct": quality[t].get("conformance_rate_pct"),
                "rules_passed": quality[t].get("rules_passed"),
                "rules_total": quality[t].get("rules_total"),
            }
            for t in GOLD_TABLES
        },
    }


def task_publish_gold_report(**context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    ti = context["ti"]
    summary = {
        "silver_inputs": ti.xcom_pull(task_ids="verify_silver_inputs"),
        "gold_build": ti.xcom_pull(task_ids="run_gold_aggregations_and_ge"),
        "gold_validation": ti.xcom_pull(task_ids="validate_gold_tables_and_quality"),
    }
    return write_execution_report(
        reports_dir=cfg.reports_dir,
        dag_id=DAG_ID,
        run_id=str(context["run_id"]),
        layer="gold",
        status="SUCCESS",
        summary=summary,
    )


_CFG = OrchestrationConfig.load(use_airflow_connections=False)

with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Orchestrate idempotent B6 Gold Delta tables (funnel_cube, session_features, kpi_hourly) & GE checks",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["panier-abandon", "b9", "gold", "kpi", "quality"],
) as dag:
    t_silver_check = PythonOperator(
        task_id="verify_silver_inputs",
        python_callable=task_verify_silver_inputs,
        pool=_CFG.spark_pool,
    )
    t_gold_run = PythonOperator(
        task_id="run_gold_aggregations_and_ge",
        python_callable=task_run_gold_aggregations,
        pool=_CFG.spark_pool,
    )
    t_gold_val = PythonOperator(
        task_id="validate_gold_tables_and_quality",
        python_callable=task_validate_gold_tables_and_quality,
        pool=_CFG.spark_pool,
    )
    t_report = PythonOperator(
        task_id="publish_gold_quality_report",
        python_callable=task_publish_gold_report,
    )

    t_silver_check >> t_gold_run >> t_gold_val >> t_report
