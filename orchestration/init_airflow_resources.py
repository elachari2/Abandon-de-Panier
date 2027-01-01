"""Idempotent initialization of Airflow pools, connections, and legacy DAG pause (Ticket B9).

Runs inside the `panier-abandon-airflow` container without ever printing secrets.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from typing import Any


def _run_airflow(args: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        ["airflow", *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(
            f"airflow {' '.join(args[:3])} failed (rc={proc.returncode}): {proc.stderr.strip()}"
        )
    return proc


def ensure_pool(pool_name: str, slots: int, description: str) -> dict[str, Any]:
    """Create or update an Airflow pool idempotently."""
    _run_airflow(["pools", "set", pool_name, str(slots), description])
    return {"pool": pool_name, "slots": slots, "status": "configured"}


def ensure_connection(
    conn_id: str,
    conn_type: str,
    host: str | None = None,
    port: int | None = None,
    schema: str | None = None,
    login: str | None = None,
    password: str | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Idempotently replace an Airflow connection without logging sensitive fields."""
    _run_airflow(["connections", "delete", conn_id], check=False)
    cmd = ["connections", "add", conn_id, "--conn-type", conn_type]
    if host is not None:
        cmd.extend(["--conn-host", host])
    if port is not None:
        cmd.extend(["--conn-port", str(port)])
    if schema is not None:
        cmd.extend(["--conn-schema", schema])
    if login is not None:
        cmd.extend(["--conn-login", login])
    if password is not None:
        cmd.extend(["--conn-password", password])
    if extra is not None:
        cmd.extend(["--conn-extra", json.dumps(extra)])
    _run_airflow(cmd)
    return {"conn_id": conn_id, "conn_type": conn_type, "host": host, "port": port, "status": "configured"}


def pause_legacy_dag(dag_id: str = "panier_abandon_batch_pipeline") -> dict[str, Any]:
    """Explicitly pause the superseded legacy DAG if present in Airflow metadata DB."""
    proc = _run_airflow(["dags", "pause", dag_id], check=False)
    return {
        "dag_id": dag_id,
        "paused_command_rc": proc.returncode,
        "status": "paused" if proc.returncode == 0 else "not_yet_parsed_or_absent",
    }


def init_all() -> dict[str, Any]:
    """Configure the Spark concurrency pool, 5 service connections, and pause legacy DAG."""
    spark_pool = os.getenv("AIRFLOW_SPARK_POOL", "spark_lakehouse_pool")
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_host, _, kafka_port_str = kafka_bootstrap.partition(":")
    kafka_port = int(kafka_port_str) if kafka_port_str.isdigit() else 9092

    pg_user = os.getenv("PG_DEBEZIUM_USER", os.getenv("POSTGRES_USER", "debezium_cdc"))
    pg_password = os.getenv("PG_DEBEZIUM_PASSWORD", os.getenv("POSTGRES_PASSWORD", ""))
    pg_db = os.getenv("POSTGRES_DB", "ecommerce")

    spark_container = os.getenv("SPARK_CONTAINER_NAME", "panier-abandon-spark-b3")
    lakehouse_root = os.getenv("LAKEHOUSE_ROOT", "/opt/lakehouse")
    project_root = os.getenv("PANIER_ABANDON_PROJECT_ROOT", "/opt/project")

    pools = [
        ensure_pool(
            spark_pool,
            slots=1,
            description="Serialized slot preventing concurrent Spark/Delta Lake writes (B9)",
        )
    ]

    connections = [
        ensure_connection(
            conn_id="panier_kafka",
            conn_type="generic",
            host=kafka_host,
            port=kafka_port,
            extra={
                "bootstrap_servers": kafka_bootstrap,
                "raw_topic": os.getenv("KAFKA_RAW_TOPIC", "ecommerce.raw.events"),
                "cdc_topic": os.getenv("KAFKA_CDC_TOPIC", "cdc.public.products"),
                "dlq_topic": os.getenv("KAFKA_DLQ_TOPIC", "ecommerce.dlq.events"),
            },
        ),
        ensure_connection(
            conn_id="panier_debezium_connect",
            conn_type="http",
            host="http://connect",
            port=8083,
            extra={"connector_name": "postgres-products-cdc"},
        ),
        ensure_connection(
            conn_id="panier_mlflow",
            conn_type="http",
            host="http://mlflow",
            port=5000,
            extra={
                "experiment_name": os.getenv("MLFLOW_EXPERIMENT_NAME", "panier_abandon_spark_mllib_b7"),
                "registered_model_name": os.getenv("MLFLOW_REGISTERED_MODEL_NAME", "panier_abandon_gbt"),
                "expected_model_version": "1",
            },
        ),
        ensure_connection(
            conn_id="panier_postgres_ecommerce",
            conn_type="postgres",
            host="postgres",
            port=5432,
            schema=pg_db,
            login=pg_user,
            password=pg_password if pg_password else None,
        ),
        ensure_connection(
            conn_id="panier_spark_docker",
            conn_type="docker",
            host=os.getenv("DOCKER_HOST", "tcp://spark-docker-proxy:2375"),
            extra={
                "container_name": spark_container,
                "project_root": project_root,
                "lakehouse_root": lakehouse_root,
            },
        ),
    ]

    legacy = pause_legacy_dag("panier_abandon_batch_pipeline")
    return {"pools": pools, "connections": connections, "legacy_dag": legacy}


if __name__ == "__main__":
    result = init_all()
    print(json.dumps(result, indent=2))
    sys.exit(0)
