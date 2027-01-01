"""Legacy Airflow DAG kept for backward compatibility (Ticket B7 -> superseded by B9).

Schedule is disabled (`None`) and the DAG is explicitly paused in Airflow so it
cannot trigger legacy pandas/scikit-learn runs automatically. Replaced by the five
modular B9 DAGs (`panier_abandon_{bronze,silver,gold,ml,global}_pipeline`).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:  # Allows syntax & config validation outside an Airflow container
    DAG = None  # type: ignore[assignment]
    BashOperator = None  # type: ignore[assignment]


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

DAG_CONFIG = {
    "dag_id": "panier_abandon_batch_pipeline",
    "schedule": None,
    "catchup": False,
    "max_active_runs": 1,
    "tags": ["panier-abandon", "legacy", "paused"],
}


def build_dag():
    if DAG is None or BashOperator is None:
        return None

    project_root = os.getenv("PANIER_ABANDON_PROJECT_ROOT", "/opt/project")
    task_env = {"PYTHONPATH": project_root}

    with DAG(
        dag_id=DAG_CONFIG["dag_id"],
        default_args=DEFAULT_ARGS,
        description="[LEGACY — PAUSED] Superseded by modular B9 DAGs; schedule disabled to avoid unintended runs",
        schedule=DAG_CONFIG["schedule"],
        start_date=datetime(2026, 12, 1),
        catchup=DAG_CONFIG["catchup"],
        max_active_runs=DAG_CONFIG["max_active_runs"],
        tags=DAG_CONFIG["tags"],
    ) as dag:
        prepare_features = BashOperator(
            task_id="prepare_causal_session_features",
            bash_command="python -m analytics.src.feature_engineering",
            cwd=project_root,
            env=task_env,
            append_env=True,
        )

        quality_validation = BashOperator(
            task_id="run_b5_quality_expectations",
            bash_command=(
                "python -c \"from pathlib import Path; "
                "from quality.expectations_suite import validate_causal_ml_dataset; "
                "r = validate_causal_ml_dataset(Path('analytics/data/processed/session_features_oct2019.parquet'), "
                "Path('quality/reports/causal_ml_quality.json')); "
                "assert r['success'], r\""
            ),
            cwd=project_root,
            env=task_env,
            append_env=True,
        )

        build_gold_kpis = BashOperator(
            task_id="refresh_gold_session_kpis",
            bash_command="python -c \"from lakehouse.medallion_runner import consume_kafka_to_medallion; consume_kafka_to_medallion()\"",
            cwd=project_root,
            env=task_env,
            append_env=True,
        )

        train_and_register_mlflow = BashOperator(
            task_id="train_and_register_mlflow_models",
            bash_command="python -m ml.train_pipeline",
            cwd=project_root,
            env=task_env,
            append_env=True,
        )

        prepare_features >> quality_validation >> build_gold_kpis >> train_and_register_mlflow
        return dag


dag = build_dag()
