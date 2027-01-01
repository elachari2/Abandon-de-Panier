"""Centralized, non-sensitive configuration for Airflow DAGs (Ticket B9).

Reads Airflow Connections when running inside Airflow, with safe environment-variable
fallbacks so DAGs can be imported and unit-tested outside an Airflow container.
Never logs or returns secrets or raw PII.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any

EXPECTED_A3_FEATURES: tuple[str, ...] = (
    "view_count",
    "unique_products_viewed",
    "session_duration",
    "average_view_price",
    "total_cart_value",
    "session_start_hour",
    "session_day_of_week",
    "has_pre_cart_view",
    "has_zero_price_cart",
)

FORBIDDEN_LOG_SUBSTRINGS: tuple[str, ...] = (
    "password",
    "secret",
    "token",
    "api_key",
    "hmac_key",
    "user_id",
    "user_session",
)


def _get_airflow_connection(conn_id: str) -> Any | None:
    """Safely look up an Airflow Connection without failing outside Airflow runtime."""
    try:
        from airflow.sdk.bases.hook import BaseHook

        return BaseHook.get_connection(conn_id)
    except Exception:
        return None


def _parse_extra(conn: Any | None) -> dict[str, Any]:
    if conn is None:
        return {}
    try:
        if hasattr(conn, "extra_dejson") and isinstance(conn.extra_dejson, dict):
            return dict(conn.extra_dejson)
        if getattr(conn, "extra", None):
            return dict(json.loads(conn.extra))
    except Exception:
        return {}
    return {}


def sanitize_payload(obj: Any) -> Any:
    """Recursively redact sensitive or PII-named keys before logging or XCom push."""
    if isinstance(obj, dict):
        cleaned: dict[str, Any] = {}
        for k, v in obj.items():
            k_low = str(k).lower()
            if any(bad in k_low for bad in FORBIDDEN_LOG_SUBSTRINGS) and not k_low.endswith("_hash"):
                cleaned[str(k)] = "[REDACTED]"
            else:
                cleaned[str(k)] = sanitize_payload(v)
        return cleaned
    if isinstance(obj, (list, tuple)):
        return [sanitize_payload(item) for item in obj]
    return obj


@dataclass(frozen=True)
class OrchestrationConfig:
    """Runtime configuration resolved from Airflow Connections and environment variables."""

    kafka_bootstrap_servers: str = "kafka:9092"
    raw_topic: str = "ecommerce.raw.events"
    cdc_topic: str = "cdc.public.products"
    dlq_topic: str = "ecommerce.dlq.events"
    debezium_connect_url: str = "http://connect:8083"
    debezium_connector_name: str = "postgres-products-cdc"
    mlflow_tracking_uri: str = "http://mlflow:5000"
    mlflow_experiment_name: str = "panier_abandon_spark_mllib_b7"
    mlflow_registered_model_name: str = "panier_abandon_gbt"
    mlflow_expected_version: str = "1"
    spark_container_name: str = "panier-abandon-spark-b3"
    spark_pool: str = "spark_lakehouse_pool"
    project_root: str = "/opt/project"
    lakehouse_root: str = "/opt/lakehouse"
    reports_dir: str = "/opt/project/orchestration/reports"

    @property
    def required_kafka_topics(self) -> tuple[str, ...]:
        return (self.raw_topic, self.cdc_topic, self.dlq_topic)

    @property
    def ml_dataset_path(self) -> str:
        return f"{self.project_root}/data/processed/session_features_oct2019_spark.parquet"

    @property
    def b7_model_path(self) -> str:
        return f"{self.lakehouse_root}/models/spark_mllib/best_pipeline_model"

    @property
    def b7_metadata_path(self) -> str:
        return f"{self.lakehouse_root}/models/spark_mllib/best_pipeline_model_metadata.json"

    @property
    def b7_summary_path(self) -> str:
        return f"{self.lakehouse_root}/models/spark_mllib/reports/b7_training_summary.json"

    @classmethod
    def load(cls, use_airflow_connections: bool = True) -> OrchestrationConfig:
        """Load config from Airflow Connections (when available) + environment defaults."""
        kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        raw_topic = os.getenv("KAFKA_RAW_TOPIC", "ecommerce.raw.events")
        cdc_topic = os.getenv("KAFKA_CDC_TOPIC", "cdc.public.products")
        dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "ecommerce.dlq.events")

        connect_url = os.getenv("DEBEZIUM_CONNECT_URL", "http://connect:8083")
        connector_name = os.getenv("DEBEZIUM_CONNECTOR_NAME", "postgres-products-cdc")

        mlflow_uri = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
        mlflow_exp = os.getenv("MLFLOW_EXPERIMENT_NAME", "panier_abandon_spark_mllib_b7")
        mlflow_model = os.getenv("MLFLOW_REGISTERED_MODEL_NAME", "panier_abandon_gbt")
        mlflow_ver = os.getenv("MLFLOW_EXPECTED_MODEL_VERSION", "1")

        spark_container = os.getenv("SPARK_CONTAINER_NAME", "panier-abandon-spark-b3")
        spark_pool = os.getenv("AIRFLOW_SPARK_POOL", "spark_lakehouse_pool")
        project_root = os.getenv("PANIER_ABANDON_PROJECT_ROOT", "/opt/project")
        lakehouse_root = os.getenv("LAKEHOUSE_ROOT", "/opt/lakehouse")
        reports_dir = os.getenv("AIRFLOW_REPORTS_DIR", f"{project_root}/orchestration/reports")

        if use_airflow_connections:
            c_kafka = _get_airflow_connection("panier_kafka")
            if c_kafka is not None:
                ex = _parse_extra(c_kafka)
                if ex.get("bootstrap_servers"):
                    kafka_bootstrap = str(ex["bootstrap_servers"])
                elif c_kafka.host:
                    kafka_bootstrap = f"{c_kafka.host}:{c_kafka.port or 9092}"
                raw_topic = str(ex.get("raw_topic", raw_topic))
                cdc_topic = str(ex.get("cdc_topic", cdc_topic))
                dlq_topic = str(ex.get("dlq_topic", dlq_topic))

            c_deb = _get_airflow_connection("panier_debezium_connect")
            if c_deb is not None:
                ex = _parse_extra(c_deb)
                if c_deb.host:
                    base = str(c_deb.host).rstrip("/")
                    if not base.startswith(("http://", "https://")):
                        base = f"http://{base}"
                    connect_url = f"{base}:{c_deb.port}" if c_deb.port and f":{c_deb.port}" not in base else base
                connector_name = str(ex.get("connector_name", connector_name))

            c_mlf = _get_airflow_connection("panier_mlflow")
            if c_mlf is not None:
                ex = _parse_extra(c_mlf)
                if c_mlf.host:
                    base = str(c_mlf.host).rstrip("/")
                    if not base.startswith(("http://", "https://")):
                        base = f"http://{base}"
                    mlflow_uri = f"{base}:{c_mlf.port}" if c_mlf.port and f":{c_mlf.port}" not in base else base
                mlflow_exp = str(ex.get("experiment_name", mlflow_exp))
                mlflow_model = str(ex.get("registered_model_name", mlflow_model))
                mlflow_ver = str(ex.get("expected_model_version", mlflow_ver))

            c_spk = _get_airflow_connection("panier_spark_docker")
            if c_spk is not None:
                ex = _parse_extra(c_spk)
                spark_container = str(ex.get("container_name", spark_container))
                project_root = str(ex.get("project_root", project_root))
                lakehouse_root = str(ex.get("lakehouse_root", lakehouse_root))

        return cls(
            kafka_bootstrap_servers=kafka_bootstrap,
            raw_topic=raw_topic,
            cdc_topic=cdc_topic,
            dlq_topic=dlq_topic,
            debezium_connect_url=connect_url,
            debezium_connector_name=connector_name,
            mlflow_tracking_uri=mlflow_uri,
            mlflow_experiment_name=mlflow_exp,
            mlflow_registered_model_name=mlflow_model,
            mlflow_expected_version=mlflow_ver,
            spark_container_name=spark_container,
            spark_pool=spark_pool,
            project_root=project_root,
            lakehouse_root=lakehouse_root,
            reports_dir=reports_dir,
        )

    def to_safe_dict(self) -> dict[str, Any]:
        return {
            "kafka_bootstrap_servers": self.kafka_bootstrap_servers,
            "required_kafka_topics": list(self.required_kafka_topics),
            "debezium_connect_url": self.debezium_connect_url,
            "debezium_connector_name": self.debezium_connector_name,
            "mlflow_tracking_uri": self.mlflow_tracking_uri,
            "mlflow_experiment_name": self.mlflow_experiment_name,
            "mlflow_registered_model_name": self.mlflow_registered_model_name,
            "mlflow_expected_version": self.mlflow_expected_version,
            "spark_container_name": self.spark_container_name,
            "spark_pool": self.spark_pool,
            "project_root": self.project_root,
            "lakehouse_root": self.lakehouse_root,
        }
