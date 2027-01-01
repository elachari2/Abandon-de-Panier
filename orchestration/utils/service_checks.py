"""Read-only service health & metadata checks for Kafka, Debezium, MLflow, and Spark (B9).

Guarantees:
- Kafka inspection NEVER consumes messages, NEVER creates a consumer group, NEVER alters offsets.
- MLflow inspection NEVER creates new Runs or Model Registry versions.
- Debezium inspection NEVER modifies connector state or configuration.
- Spark inspection NEVER restarts or kills active streaming queries.
"""

from __future__ import annotations

import logging
from typing import Any, Sequence

import requests

from orchestration.utils.config import EXPECTED_A3_FEATURES

logger = logging.getLogger("panier_abandon.orchestration.checks")


class ServiceUnavailableError(RuntimeError):
    """Raised when a required platform service is unreachable or unhealthy."""


def check_kafka_metadata(
    bootstrap_servers: str,
    required_topics: Sequence[str],
    timeout_ms: int = 5000,
) -> dict[str, Any]:
    """Inspect Kafka broker availability, topics, and end offsets WITHOUT consuming messages."""
    try:
        from kafka import KafkaConsumer, TopicPartition
    except ImportError as exc:
        raise ServiceUnavailableError(f"kafka client not installed: {exc}") from exc

    consumer = None
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",") if s.strip()],
            group_id=None,
            enable_auto_commit=False,
            request_timeout_ms=timeout_ms,
            api_version_auto_timeout_ms=timeout_ms,
        )
        available_topics = set(consumer.topics())
        missing = [t for t in required_topics if t not in available_topics]
        if missing:
            raise ServiceUnavailableError(
                f"Kafka broker '{bootstrap_servers}' missing required topics: {missing}"
            )

        topic_stats: dict[str, Any] = {}
        for topic in required_topics:
            part_ids = sorted(consumer.partitions_for_topic(topic) or [])
            tps = [TopicPartition(topic, p) for p in part_ids]
            end_offs = consumer.end_offsets(tps) if tps else {}
            per_part = {str(tp.partition): int(off) for tp, off in end_offs.items()}
            topic_stats[topic] = {
                "partitions": len(part_ids),
                "end_offsets": per_part,
                "total_messages": sum(per_part.values()),
            }

        result = {
            "status": "OK",
            "bootstrap_servers": bootstrap_servers,
            "consumed_messages": 0,
            "topics": topic_stats,
        }
        logger.info("Kafka read-only metadata check OK: %s", result)
        return result
    except ServiceUnavailableError:
        raise
    except Exception as exc:
        raise ServiceUnavailableError(
            f"Kafka broker unreachable at '{bootstrap_servers}': {exc}"
        ) from exc
    finally:
        if consumer is not None:
            try:
                consumer.close()
            except Exception:
                pass


def check_debezium_connector(
    connect_url: str,
    connector_name: str,
    timeout: int = 10,
) -> dict[str, Any]:
    """Verify Kafka Connect / Debezium REST API and connector RUNNING status."""
    url = f"{connect_url.rstrip('/')}/connectors/{connector_name}/status"
    try:
        resp = requests.get(url, timeout=timeout)
    except requests.RequestException as exc:
        raise ServiceUnavailableError(
            f"Debezium Connect unreachable at '{url}': {exc}"
        ) from exc

    if resp.status_code != 200:
        raise ServiceUnavailableError(
            f"Debezium connector '{connector_name}' returned HTTP {resp.status_code}"
        )

    payload = resp.json()
    conn_state = str((payload.get("connector") or {}).get("state", "UNKNOWN"))
    tasks = payload.get("tasks") or []
    task_states = [str(t.get("state", "UNKNOWN")) for t in tasks]

    if conn_state != "RUNNING" or not tasks or any(s != "RUNNING" for s in task_states):
        raise ServiceUnavailableError(
            f"Debezium connector '{connector_name}' not healthy: connector={conn_state}, tasks={task_states}"
        )

    result = {
        "status": "OK",
        "connector_name": connector_name,
        "connector_state": conn_state,
        "tasks_count": len(tasks),
        "task_states": task_states,
    }
    logger.info("Debezium CDC check OK: %s", result)
    return result


def check_mlflow_registry_model(
    tracking_uri: str,
    experiment_name: str,
    model_name: str,
    expected_version: str = "1",
    timeout: int = 10,
) -> dict[str, Any]:
    """Read-only verification of MLflow Tracking Server, experiment, and Model Registry v1."""
    import os

    base = tracking_uri.rstrip("/")
    mlf_user = os.getenv("MLFLOW_TRACKING_USERNAME", "").strip()
    mlf_pass = os.getenv("MLFLOW_TRACKING_PASSWORD", "").strip()
    req_auth = (mlf_user, mlf_pass) if (mlf_user and mlf_pass) else None

    try:
        health_resp = requests.get(f"{base}/health", timeout=timeout)
    except requests.RequestException as exc:
        raise ServiceUnavailableError(
            f"MLflow Tracking Server unreachable at '{base}': {exc}"
        ) from exc

    if health_resp.status_code != 200:
        raise ServiceUnavailableError(
            f"MLflow /health returned HTTP {health_resp.status_code}"
        )

    api = f"{base}/api/2.0/mlflow"
    try:
        exp_resp = requests.get(
            f"{api}/experiments/get-by-name",
            params={"experiment_name": experiment_name},
            auth=req_auth,
            timeout=timeout,
        )
        exp_resp.raise_for_status()
        exp = exp_resp.json()["experiment"]

        mv_resp = requests.get(
            f"{api}/model-versions/get",
            params={"name": model_name, "version": str(expected_version)},
            auth=req_auth,
            timeout=timeout,
        )
        mv_resp.raise_for_status()
        mv = mv_resp.json()["model_version"]
    except requests.RequestException as exc:
        raise ServiceUnavailableError(
            f"MLflow API lookup failed for '{model_name}' v{expected_version}: {exc}"
        ) from exc

    if str(mv.get("status")) != "READY":
        raise ServiceUnavailableError(
            f"Registered model '{model_name}' v{expected_version} status is '{mv.get('status')}', expected READY."
        )

    tags = {str(t["key"]): str(t["value"]) for t in (mv.get("tags") or [])}
    recorded_features = [f.strip() for f in tags.get("features", "").split(",") if f.strip()]
    if recorded_features != list(EXPECTED_A3_FEATURES):
        raise ServiceUnavailableError(
            f"MLflow model '{model_name}' v{expected_version} features mismatch: {recorded_features}"
        )

    result = {
        "status": "OK",
        "tracking_uri": base,
        "experiment_id": str(exp.get("experiment_id")),
        "experiment_name": str(exp.get("name")),
        "model_uri": f"models:/{model_name}/{mv.get('version')}",
        "registered_model_name": model_name,
        "version": str(mv.get("version")),
        "registry_status": str(mv.get("status")),
        "current_stage": str(mv.get("current_stage")),
        "run_id": str(mv.get("run_id")),
        "source": str(mv.get("source")),
        "spark_version": tags.get("spark_version"),
        "mlflow_version": tags.get("mlflow_version"),
        "test_roc_auc": tags.get("test_roc_auc"),
        "test_pr_auc": tags.get("test_pr_auc"),
        "val_roc_auc": tags.get("val_roc_auc"),
        "promotion_status": tags.get("promotion_status"),
        "features_count": len(recorded_features),
    }
    logger.info("MLflow read-only registry check OK: %s", result)
    return result


def check_spark_container_status(container_name: str) -> dict[str, Any]:
    """Verify the independent Spark container is running and inspect active Spark JVMs."""
    try:
        import docker
    except ImportError as exc:
        raise ServiceUnavailableError(f"docker SDK not installed: {exc}") from exc

    try:
        client = docker.from_env()
        container = client.containers.get(container_name)
    except Exception as exc:
        raise ServiceUnavailableError(
            f"Spark container '{container_name}' not accessible via Docker: {exc}"
        ) from exc

    if container.status != "running":
        raise ServiceUnavailableError(
            f"Spark container '{container_name}' status is '{container.status}', expected 'running'."
        )

    exec_res = container.exec_run(["ps", "-eo", "pid,args"], demux=True)
    stdout_bytes = exec_res.output[0] if isinstance(exec_res.output, tuple) else exec_res.output
    lines = (stdout_bytes or b"").decode("utf-8", errors="replace").splitlines()
    active_streams = [
        ln.strip()[:160]
        for ln in lines
        if any(tok in ln for tok in ("streaming.spark", "streaming.lakehouse", "org.apache.spark.deploy.SparkSubmit"))
    ]

    result = {
        "status": "OK",
        "container_name": container_name,
        "container_status": container.status,
        "image_tags": list(container.image.tags or []),
        "active_spark_processes_count": len(active_streams),
        "has_active_spark_stream": len(active_streams) > 0,
    }
    logger.info("Spark container check OK: %s", result)
    return result
