"""MLflow Experiment Tracking for historical B7 results (Parcours A) & future runs (Parcours B).

Strict guarantees:
- NEVER invents missing metrics or fills absent partition metrics with 0.
- NEVER confuses Train, Validation, and Test metrics (`train_*`, `val_*`, `test_*`).
- NEVER modifies B7 artifacts, parameters, or results.
- Idempotent historical backfill via deterministic `b7_historical_key` tag.
- Zero personal identifiers or secrets logged to MLflow.
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

import mlflow
from mlflow.tracking import MlflowClient

from ml.config import ML_FEATURE_COLUMNS
from ml.mlflow_config import MLflowConfig, MLflowConnectionError, check_tracking_server

PARTITION_SCALAR_METRICS: tuple[str, ...] = (
    "accuracy",
    "precision",
    "recall",
    "f1_score",
    "roc_auc",
    "pr_auc",
    "rows_evaluated",
)


def create_mlflow_client(config: MLflowConfig) -> MlflowClient:
    """Validate connectivity and return a configured `MlflowClient`."""
    check_tracking_server(config.tracking_uri, timeout=config.request_timeout_seconds)
    mlflow.set_tracking_uri(config.tracking_uri)
    return MlflowClient(tracking_uri=config.tracking_uri)


def get_or_create_experiment(
    client: MlflowClient,
    experiment_name: str,
    tags: dict[str, str] | None = None,
) -> str:
    """Idempotently retrieve or create a named MLflow experiment."""
    try:
        existing = client.get_experiment_by_name(experiment_name)
        if existing is not None:
            if existing.lifecycle_stage == "deleted":
                client.restore_experiment(existing.experiment_id)
            return str(existing.experiment_id)
        exp_id = client.create_experiment(name=experiment_name, tags=tags or {})
        return str(exp_id)
    except Exception as exc:
        raise MLflowConnectionError(
            f"Failed to get/create MLflow experiment '{experiment_name}': {exc}"
        ) from exc


def extract_partition_metrics(
    prefix: str,
    metrics_dict: dict[str, Any] | None,
) -> dict[str, float]:
    """Extract strictly present, non-null numeric metrics for a single partition.

    NEVER invents defaults for absent or None metrics.
    """
    if not metrics_dict:
        return {}
    out: dict[str, float] = {}
    for key in PARTITION_SCALAR_METRICS:
        val = metrics_dict.get(key)
        if val is not None:
            out[f"{prefix}_{key}"] = float(val)

    cm = metrics_dict.get("confusion_matrix")
    if isinstance(cm, dict):
        for cm_k in ("tp", "fp", "tn", "fn"):
            val = cm.get(cm_k)
            if val is not None:
                out[f"{prefix}_cm_{cm_k}"] = float(val)

    per_class = metrics_dict.get("per_class")
    if isinstance(per_class, dict):
        for cls_key, cls_prefix in (
            ("class_0_abandoned", f"{prefix}_class0"),
            ("class_1_purchased", f"{prefix}_class1"),
        ):
            cls_m = per_class.get(cls_key)
            if isinstance(cls_m, dict):
                for m_k in ("precision", "recall", "f1_score", "support"):
                    val = cls_m.get(m_k)
                    if val is not None:
                        out[f"{cls_prefix}_{m_k}"] = float(val)
    return out


def build_safe_run_params(
    model_comp: dict[str, Any],
    summary: dict[str, Any],
    threshold: float = 0.5,
) -> dict[str, str]:
    """Build non-PII MLflow parameters dictionary from a B7 training summary entry."""
    params: dict[str, str] = {
        "model_name": str(model_comp["name"]),
        "model_family": str(model_comp["family"]),
        "uses_scaler": str(bool(model_comp.get("uses_scaler", False))),
        "uses_imputer": str(bool(model_comp.get("uses_imputer", False))),
        "features": ",".join(ML_FEATURE_COLUMNS),
        "num_features": str(len(ML_FEATURE_COLUMNS)),
        "temporal_split": "train(2019-10-01..20)|validation(2019-10-21..25)|test(2019-10-26..30)",
        "classification_threshold": str(threshold),
        "horizon_seconds": "7200",
        "spark_version": str(summary.get("spark_version", "3.5.3")),
    }
    for k, v in (model_comp.get("params") or {}).items():
        if v is not None:
            params[str(k)] = str(v)

    prep = summary.get("preparation") or {}
    for k in (
        "rows_before_filtering",
        "multi_user_sessions_excluded",
        "right_censor_margin_excluded",
        "rows_after_filtering",
    ):
        if prep.get(k) is not None:
            params[f"dataset_{k}"] = str(prep[k])

    splits_stats = (summary.get("validation") or {}).get("stats", {}).get("splits", {})
    for s_name in ("train", "validation", "test"):
        s_info = splits_stats.get(s_name) or {}
        if s_info.get("rows") is not None:
            params[f"split_{s_name}_rows"] = str(s_info["rows"])
        if s_info.get("positive_rate") is not None:
            params[f"split_{s_name}_pos_rate"] = str(s_info["positive_rate"])

    return params


def _find_existing_historical_run(
    client: MlflowClient,
    experiment_id: str,
    historical_key: str,
) -> str | None:
    """Return existing FINISHED run_id matching `b7_historical_key`, or None."""
    safe_key = historical_key.replace("'", "")
    runs = client.search_runs(
        experiment_ids=[experiment_id],
        filter_string=f"tags.b7_historical_key = '{safe_key}' AND attributes.status = 'FINISHED'",
        max_results=1,
    )
    return str(runs[0].info.run_id) if runs else None


def log_single_model_run(
    client: MlflowClient,
    experiment_id: str,
    model_comp: dict[str, Any],
    summary: dict[str, Any],
    is_selected: bool,
    ingestion_mode: str,
    historical_key: str | None = None,
    summary_file_path: Path | None = None,
    metadata_file_path: Path | None = None,
    threshold: float = 0.5,
) -> dict[str, Any]:
    """Log one model run (params, strict partition metrics, JSON artifacts) idempotently."""
    model_name = str(model_comp["name"])
    if historical_key is not None:
        existing_id = _find_existing_historical_run(client, experiment_id, historical_key)
        if existing_id is not None:
            return {
                "model_name": model_name,
                "model_family": str(model_comp["family"]),
                "run_id": existing_id,
                "already_existed": True,
                "is_selected": is_selected,
            }

    tags = {
        "ticket": "B7",
        "tracked_by_ticket": "B8",
        "ingestion_mode": ingestion_mode,
        "model_name": model_name,
        "model_family": str(model_comp["family"]),
        "selected_for_registry": "true" if is_selected else "false",
        "dataset_validation_passed": str(bool((summary.get("validation") or {}).get("is_valid", False))).lower(),
        "mlflow_client_version": mlflow.__version__,
    }
    if historical_key is not None:
        tags["b7_historical_key"] = historical_key

    run_name = f"b7_{model_name}" if ingestion_mode == "historical_backfill" else f"train_{model_name}"
    params = build_safe_run_params(model_comp, summary, threshold=threshold)

    metrics: dict[str, float] = {}
    metrics.update(extract_partition_metrics("train", model_comp.get("train_metrics")))
    metrics.update(extract_partition_metrics("val", model_comp.get("validation_metrics")))
    if model_comp.get("train_time_seconds") is not None:
        metrics["train_time_seconds"] = float(model_comp["train_time_seconds"])
    if model_comp.get("train_minus_val_roc_auc") is not None:
        metrics["train_minus_val_roc_auc"] = float(model_comp["train_minus_val_roc_auc"])

    # ONLY log Test metrics for the selected model actually evaluated on Test (never invent!)
    if is_selected:
        test_m = (summary.get("training") or {}).get("test_metrics")
        metrics.update(extract_partition_metrics("test", test_m))

    with mlflow.start_run(experiment_id=experiment_id, run_name=run_name, tags=tags) as run:
        run_id = str(run.info.run_id)
        mlflow.log_params(params)
        if metrics:
            mlflow.log_metrics(metrics)

        with tempfile.TemporaryDirectory(prefix="mlflow_art_") as td:
            art_dir = Path(td)
            # Feature importance artifact
            if model_comp.get("feature_importance"):
                fi_path = art_dir / f"{model_name}_feature_importance.json"
                fi_path.write_text(json.dumps(model_comp["feature_importance"], indent=2), encoding="utf-8")
                mlflow.log_artifact(str(fi_path), artifact_path="analysis")

            # Validation threshold study (for selected model)
            if is_selected and (summary.get("training") or {}).get("validation_threshold_analysis"):
                thr_path = art_dir / "validation_threshold_analysis.json"
                thr_path.write_text(
                    json.dumps(summary["training"]["validation_threshold_analysis"], indent=2),
                    encoding="utf-8",
                )
                mlflow.log_artifact(str(thr_path), artifact_path="analysis")

            # Data validation audit JSON (zero PII)
            val_path = art_dir / "data_validation_report.json"
            val_path.write_text(json.dumps(summary.get("validation") or {}, indent=2, default=str), encoding="utf-8")
            mlflow.log_artifact(str(val_path), artifact_path="validation")

        # Original B7 reports (read-only upload, never modifying source files)
        if summary_file_path is not None and summary_file_path.is_file():
            mlflow.log_artifact(str(summary_file_path), artifact_path="b7_reports")
        if is_selected and metadata_file_path is not None and metadata_file_path.is_file():
            mlflow.log_artifact(str(metadata_file_path), artifact_path="b7_reports")

    return {
        "model_name": model_name,
        "model_family": str(model_comp["family"]),
        "run_id": run_id,
        "already_existed": False,
        "is_selected": is_selected,
        "params_logged": len(params),
        "metrics_logged": len(metrics),
    }


def register_historical_b7_runs(config: MLflowConfig) -> dict[str, Any]:
    """Parcours A: Idempotently register all 3 historical B7 model runs without retraining."""
    if not config.b7_summary_path.is_file():
        raise FileNotFoundError(f"B7 training summary not found: {config.b7_summary_path}")
    if not config.b7_metadata_path.is_file():
        raise FileNotFoundError(f"B7 model metadata not found: {config.b7_metadata_path}")

    summary = json.loads(config.b7_summary_path.read_text(encoding="utf-8"))
    metadata = json.loads(config.b7_metadata_path.read_text(encoding="utf-8"))
    saved_at_utc = str(metadata.get("saved_at_utc", "b7_unknown"))

    client = create_mlflow_client(config)
    exp_id = get_or_create_experiment(
        client,
        config.experiment_name,
        tags={
            "project": "PANIER_ABANDON",
            "architecture": "Kappa_Lakehouse_Medallion",
            "ml_engine": "Apache_Spark_MLlib_3.5.3",
            "horizon_seconds": "7200",
        },
    )

    training = summary["training"]
    selected_name = str(training["selected_model_name"])
    runs_out: list[dict[str, Any]] = []

    for comp in training["model_comparisons"]:
        m_name = str(comp["name"])
        hist_key = f"ticket_b7:{m_name}:{saved_at_utc}"
        res = log_single_model_run(
            client=client,
            experiment_id=exp_id,
            model_comp=comp,
            summary=summary,
            is_selected=(m_name == selected_name),
            ingestion_mode="historical_backfill",
            historical_key=hist_key,
            summary_file_path=config.b7_summary_path,
            metadata_file_path=config.b7_metadata_path,
            threshold=config.default_threshold,
        )
        runs_out.append(res)

    return {
        "tracking_uri": config.tracking_uri,
        "experiment_id": exp_id,
        "experiment_name": config.experiment_name,
        "selected_model_name": selected_name,
        "saved_at_utc": saved_at_utc,
        "runs": runs_out,
    }


def log_future_training_to_mlflow(
    config: MLflowConfig,
    pipeline_output: dict[str, Any],
    best_model: Any | None = None,
    register_model: bool = False,
) -> dict[str, Any]:
    """Parcours B: Log a fresh Spark MLlib training execution to MLflow."""
    client = create_mlflow_client(config)
    exp_id = get_or_create_experiment(
        client,
        config.experiment_name,
        tags={"project": "PANIER_ABANDON", "ml_engine": "Apache_Spark_MLlib_3.5.3"},
    )
    training = pipeline_output["training"]
    selected_name = str(training["selected_model_name"])
    runs_out: list[dict[str, Any]] = []
    selected_run_id: str | None = None

    for comp in training["model_comparisons"]:
        m_name = str(comp["name"])
        is_sel = m_name == selected_name
        res = log_single_model_run(
            client=client,
            experiment_id=exp_id,
            model_comp=comp,
            summary=pipeline_output,
            is_selected=is_sel,
            ingestion_mode="live_training",
            historical_key=None,
            threshold=config.default_threshold,
        )
        if is_sel:
            selected_run_id = res["run_id"]
        runs_out.append(res)

    registered_info = None
    if register_model and best_model is not None and selected_run_id is not None:
        from ml.mlflow_registry import register_spark_model_version

        registered_info = register_spark_model_version(
            client=client,
            config=config,
            spark_model=best_model,
            run_id=selected_run_id,
            spark_version=str(pipeline_output.get("spark_version", "3.5.3")),
            test_metrics=training.get("test_metrics") or {},
            validation_metrics=training.get("selected_validation_metrics") or {},
            params=training.get("selected_model_params") or {},
            ticket_ref="B7",
        )

    return {
        "tracking_uri": config.tracking_uri,
        "experiment_id": exp_id,
        "experiment_name": config.experiment_name,
        "runs": runs_out,
        "registered_model": registered_info,
    }
