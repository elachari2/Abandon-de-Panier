"""Airflow DAG for Panier Abandon batch orchestration (Ticket B7).

Orchestrates batch data preparation, quality validation, Gold aggregations,
and MLflow model training/evaluation. Does NOT orchestrate individual Kafka
micro-events (handled continuously by Spark Structured Streaming).
"""

from __future__ import annotations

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
    "schedule": "0 2 * * *",
    "catchup": False,
    "max_active_runs": 1,
    "tags": ["panier-abandon", "medallion", "quality", "mlflow"],
}


def build_dag():
    if DAG is None or BashOperator is None:
        return None

    with DAG(
        dag_id=DAG_CONFIG["dag_id"],
        default_args=DEFAULT_ARGS,
        description="Orchestrate causal feature prep, B5 quality checks, Gold KPIs, and MLflow training",
        schedule=DAG_CONFIG["schedule"],
        start_date=datetime(2026, 12, 1),
        catchup=DAG_CONFIG["catchup"],
        max_active_runs=DAG_CONFIG["max_active_runs"],
        tags=DAG_CONFIG["tags"],
    ) as dag:
        prepare_features = BashOperator(
            task_id="prepare_causal_session_features",
            bash_command="python -m analytics.src.feature_engineering",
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
        )

        build_gold_kpis = BashOperator(
            task_id="refresh_gold_session_kpis",
            bash_command="python -c \"from lakehouse.medallion_runner import consume_kafka_to_medallion; consume_kafka_to_medallion()\"",
        )

        train_and_register_mlflow = BashOperator(
            task_id="train_and_register_mlflow_models",
            bash_command="python -m ml.train_pipeline",
        )

        prepare_features >> quality_validation >> build_gold_kpis >> train_and_register_mlflow
        return dag


dag = build_dag()
