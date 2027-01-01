"""Centralized configuration and health checks for MLflow Tracking & Registry (Ticket B8)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import requests

try:
    from dotenv import load_dotenv
except ImportError:
    def load_dotenv(*_args: object, **_kwargs: object) -> bool:
        return False


class MLflowConnectionError(RuntimeError):
    """Raised when the MLflow Tracking Server is unreachable or returns an error."""


class ModelCompatibilityError(ValueError):
    """Raised when a registered MLflow model is incompatible with current Spark/features."""


DEFAULT_TRACKING_URI = "http://mlflow:5000"
DEFAULT_EXPERIMENT_NAME = "panier_abandon_spark_mllib_b7"
DEFAULT_REGISTERED_MODEL_NAME = "panier_abandon_gbt"


@dataclass(frozen=True)
class MLflowConfig:
    """Non-sensitive MLflow Tracking Server and Model Registry configuration."""

    tracking_uri: str = DEFAULT_TRACKING_URI
    experiment_name: str = DEFAULT_EXPERIMENT_NAME
    registered_model_name: str = DEFAULT_REGISTERED_MODEL_NAME
    lakehouse_root: Path = Path("/opt/lakehouse")
    default_threshold: float = 0.5
    dfs_tmpdir: str = "/tmp/mlflow_spark_tmp"
    request_timeout_seconds: int = 10

    @property
    def b7_model_path(self) -> Path:
        return self.lakehouse_root / "models" / "spark_mllib" / "best_pipeline_model"

    @property
    def b7_metadata_path(self) -> Path:
        return self.lakehouse_root / "models" / "spark_mllib" / "best_pipeline_model_metadata.json"

    @property
    def b7_summary_path(self) -> Path:
        return self.lakehouse_root / "models" / "spark_mllib" / "reports" / "b7_training_summary.json"

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> MLflowConfig:
        if env_file is not None:
            load_dotenv(dotenv_path=env_file, override=False)
        else:
            load_dotenv(override=False)
        return cls(
            tracking_uri=os.getenv("MLFLOW_TRACKING_URI", DEFAULT_TRACKING_URI),
            experiment_name=os.getenv("MLFLOW_EXPERIMENT_NAME", DEFAULT_EXPERIMENT_NAME),
            registered_model_name=os.getenv(
                "MLFLOW_REGISTERED_MODEL_NAME", DEFAULT_REGISTERED_MODEL_NAME
            ),
            lakehouse_root=Path(os.getenv("LAKEHOUSE_ROOT", "/opt/lakehouse")),
        )


def check_tracking_server(tracking_uri: str, timeout: int = 5) -> dict[str, object]:
    """Verify HTTP connectivity to the MLflow Tracking Server (without leaking secrets)."""
    if not tracking_uri.startswith(("http://", "https://")):
        return {"tracking_uri": tracking_uri, "mode": "local_uri", "healthy": True}

    health_url = tracking_uri.rstrip("/") + "/health"
    try:
        resp = requests.get(health_url, timeout=timeout)
    except requests.RequestException as exc:
        raise MLflowConnectionError(
            f"Cannot reach MLflow Tracking Server at '{tracking_uri}': {exc}"
        ) from exc

    if resp.status_code != 200:
        raise MLflowConnectionError(
            f"MLflow Tracking Server at '{tracking_uri}' returned HTTP {resp.status_code}."
        )
    return {
        "tracking_uri": tracking_uri,
        "health_url": health_url,
        "status_code": resp.status_code,
        "body": resp.text.strip(),
        "healthy": True,
    }
