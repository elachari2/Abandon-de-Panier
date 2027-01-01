"""DAG 5 — Global End-to-End Medallion & ML Orchestrator (Ticket B9).

Coordinates the four specialized layer DAGs strictly sequentially:
    Bronze -> Silver -> Gold -> Machine Learning

Guarantees:
- No circular dependencies.
- Gold never starts if Silver fails; ML never starts if Gold fails.
- No concurrent Spark/Delta writes (sequential triggering + `spark_lakehouse_pool` slots=1).
- Manual trigger only (`schedule=None`, `catchup=False`, `max_active_runs=1`).
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG

from orchestration.utils.config import OrchestrationConfig
from orchestration.utils.spark_executor import write_execution_report

DAG_ID = "panier_abandon_global_pipeline"

DEFAULT_ARGS = {
    "owner": "panier-abandon",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
}

LAYER_DAGS = (
    ("bronze", "panier_abandon_bronze_pipeline"),
    ("silver", "panier_abandon_silver_pipeline"),
    ("gold", "panier_abandon_gold_pipeline"),
    ("machine_learning", "panier_abandon_ml_pipeline"),
)


def task_publish_global_summary(**context: Any) -> dict[str, Any]:
    cfg = OrchestrationConfig.load()
    reports_dir = Path(cfg.reports_dir)
    layer_statuses: dict[str, Any] = {}
    for layer_name, sub_dag_id in LAYER_DAGS:
        latest = reports_dir / f"{sub_dag_id}__latest.json"
        if latest.is_file():
            data = json.loads(latest.read_text(encoding="utf-8"))
            layer_statuses[layer_name] = {
                "dag_id": sub_dag_id,
                "status": data.get("status"),
                "executed_at_utc": data.get("executed_at_utc"),
                "run_id": data.get("run_id"),
            }
        else:
            layer_statuses[layer_name] = {"dag_id": sub_dag_id, "status": "REPORT_MISSING"}

    return write_execution_report(
        reports_dir=cfg.reports_dir,
        dag_id=DAG_ID,
        run_id=str(context["run_id"]),
        layer="global",
        status="SUCCESS",
        summary={"sequence": [d for _, d in LAYER_DAGS], "layers": layer_statuses},
    )


with DAG(
    dag_id=DAG_ID,
    default_args=DEFAULT_ARGS,
    description="Sequential Medallion & ML orchestrator: Bronze -> Silver -> Gold -> Machine Learning",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    tags=["panier-abandon", "b9", "global", "medallion"],
) as dag:
    t_bronze = TriggerDagRunOperator(
        task_id="trigger_bronze_pipeline",
        trigger_dag_id="panier_abandon_bronze_pipeline",
        conf={"triggered_by": DAG_ID, "parent_run_id": "{{ run_id }}"},
        wait_for_completion=True,
        poke_interval=5,
        allowed_states=["success"],
        failed_states=["failed"],
    )
    t_silver = TriggerDagRunOperator(
        task_id="trigger_silver_pipeline",
        trigger_dag_id="panier_abandon_silver_pipeline",
        conf={"triggered_by": DAG_ID, "parent_run_id": "{{ run_id }}"},
        wait_for_completion=True,
        poke_interval=5,
        allowed_states=["success"],
        failed_states=["failed"],
    )
    t_gold = TriggerDagRunOperator(
        task_id="trigger_gold_pipeline",
        trigger_dag_id="panier_abandon_gold_pipeline",
        conf={"triggered_by": DAG_ID, "parent_run_id": "{{ run_id }}"},
        wait_for_completion=True,
        poke_interval=5,
        allowed_states=["success"],
        failed_states=["failed"],
    )
    t_ml = TriggerDagRunOperator(
        task_id="trigger_ml_pipeline",
        trigger_dag_id="panier_abandon_ml_pipeline",
        conf={"triggered_by": DAG_ID, "parent_run_id": "{{ run_id }}"},
        wait_for_completion=True,
        poke_interval=5,
        allowed_states=["success"],
        failed_states=["failed"],
    )
    t_global_summary = PythonOperator(
        task_id="publish_global_summary",
        python_callable=task_publish_global_summary,
    )

    t_bronze >> t_silver >> t_gold >> t_ml >> t_global_summary
