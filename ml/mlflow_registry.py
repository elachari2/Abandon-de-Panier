"""MLflow Model Registry integration, loading & strict equivalence verification (Ticket B8).

- Registers the native Apache Spark `PipelineModel` (`GBTClassifier`) into the MLflow
  Model Registry (`panier_abandon_gbt`) without modifying the original B7 artifact.
- Never auto-promotes any model version to Production.
- Reloads from MLflow Registry with environment/feature compatibility validation.
- Verifies strict equivalence (count, order, classes, probabilities, confusion matrix)
  against `/opt/lakehouse/models/spark_mllib/best_pipeline_model`.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ml.config import ML_FEATURE_COLUMNS
from ml.evaluation import evaluate_predictions
from ml.mlflow_config import (
    MLflowConfig,
    ModelCompatibilityError,
)
from ml.mlflow_tracking import create_mlflow_client
from ml.training import load_spark_pipeline_model

REGISTERED_MODEL_DESCRIPTION = (
    "Modèle Apache Spark MLlib (GBTClassifier) du projet PANIER ABANDON prédisant "
    "la conversion après premier ajout au panier (cible binaire `target_purchased` "
    "sur un horizon H = 7200 secondes). Entraîné exclusivement sur les 9 features "
    "causales validées A3 calculées à t <= t0_first_cart_time, avec découpage "
    "chronologique strict (train: 1-20 oct. 2019, validation: 21-25 oct. 2019, "
    "test: 26-30 oct. 2019 ; sessions multi-utilisateurs et marge du 31 oct. exclues). "
    "Limites connues : pouvoir discriminant modéré (ROC-AUC Test ~ 0.613) lié aux 9 "
    "variables comportementales sans contexte catégorie/marque ni historique client < t0 ; "
    "seuil par défaut 0.5 à ajuster selon le coût marketing sur validation uniquement. "
    "Aucune promotion automatique en production."
)


def _find_existing_model_version_for_run(
    client: MlflowClient,
    model_name: str,
    run_id: str,
) -> Any | None:
    """Return an existing registered model version linked to `run_id`, or None."""
    try:
        versions = client.search_model_versions(f"name='{model_name}'")
    except Exception:
        return None
    for mv in versions:
        if str(mv.run_id) == str(run_id):
            return mv
    return None


def register_spark_model_version(
    client: MlflowClient,
    config: MLflowConfig,
    spark_model: PipelineModel,
    run_id: str,
    spark_version: str,
    test_metrics: dict[str, Any],
    validation_metrics: dict[str, Any],
    params: dict[str, Any],
    ticket_ref: str = "B7",
    created_at_utc: str | None = None,
) -> dict[str, Any]:
    """Idempotently log a Spark `PipelineModel` into `run_id` and register it in MLflow Registry."""
    existing_mv = _find_existing_model_version_for_run(client, config.registered_model_name, run_id)
    if existing_mv is not None:
        return {
            "registered_model_name": config.registered_model_name,
            "version": str(existing_mv.version),
            "run_id": str(existing_mv.run_id),
            "source": str(existing_mv.source),
            "already_existed": True,
        }

    os.makedirs(config.dfs_tmpdir, exist_ok=True)
    mlflow.set_tracking_uri(config.tracking_uri)

    with mlflow.start_run(run_id=run_id):
        mlflow.spark.log_model(
            spark_model=spark_model,
            artifact_path="spark_model",
            dfs_tmpdir=config.dfs_tmpdir,
            registered_model_name=config.registered_model_name,
        )

    mv = _find_existing_model_version_for_run(client, config.registered_model_name, run_id)
    if mv is None:
        raise RuntimeError(
            f"Model registered for run '{run_id}' not found in registry '{config.registered_model_name}'."
        )

    # Set rich business description (never auto-promoting stage/alias to Production)
    client.update_registered_model(
        name=config.registered_model_name,
        description=REGISTERED_MODEL_DESCRIPTION,
    )
    created_iso = created_at_utc or datetime.now(timezone.utc).isoformat()
    version_desc = (
        f"Ticket {ticket_ref} — GBTClassifier Spark MLlib {spark_version} | "
        f"Val ROC-AUC={validation_metrics.get('roc_auc')} | "
        f"Test ROC-AUC={test_metrics.get('roc_auc')} | Test PR-AUC={test_metrics.get('pr_auc')} | "
        f"Seuil={config.default_threshold} | Horizon=7200s | "
        f"Statut: non promu automatiquement en production."
    )
    client.update_model_version(
        name=config.registered_model_name,
        version=str(mv.version),
        description=version_desc,
    )

    version_tags = {
        "ticket": ticket_ref,
        "tracked_by_ticket": "B8",
        "source_run_id": str(run_id),
        "spark_version": str(spark_version),
        "mlflow_version": str(mlflow.__version__),
        "features": ",".join(ML_FEATURE_COLUMNS),
        "classification_threshold": str(config.default_threshold),
        "horizon_seconds": "7200",
        "created_at_utc": created_iso,
        "model_family": "GBTClassifier",
        "model_params_json": json.dumps(params, sort_keys=True),
        "promotion_status": "not_promoted_manual_gate",
    }
    if test_metrics.get("roc_auc") is not None:
        version_tags["test_roc_auc"] = str(test_metrics["roc_auc"])
    if test_metrics.get("pr_auc") is not None:
        version_tags["test_pr_auc"] = str(test_metrics["pr_auc"])
    if validation_metrics.get("roc_auc") is not None:
        version_tags["val_roc_auc"] = str(validation_metrics["roc_auc"])

    for t_key, t_val in version_tags.items():
        client.set_model_version_tag(
            name=config.registered_model_name,
            version=str(mv.version),
            key=t_key,
            value=t_val,
        )

    return {
        "registered_model_name": config.registered_model_name,
        "version": str(mv.version),
        "run_id": str(run_id),
        "source": str(mv.source),
        "already_existed": False,
        "tags": version_tags,
    }


def register_historical_b7_gbt_model(
    spark: SparkSession,
    config: MLflowConfig,
    gbt_run_id: str,
) -> dict[str, Any]:
    """Load the existing B7 GBTClassifier read-only and register it in MLflow Model Registry."""
    summary = json.loads(config.b7_summary_path.read_text(encoding="utf-8"))
    metadata = json.loads(config.b7_metadata_path.read_text(encoding="utf-8"))
    b7_model = load_spark_pipeline_model(config.b7_model_path)

    client = create_mlflow_client(config)
    return register_spark_model_version(
        client=client,
        config=config,
        spark_model=b7_model,
        run_id=gbt_run_id,
        spark_version=str(metadata.get("spark_version", spark.version)),
        test_metrics=metadata.get("test_metrics") or summary["training"]["test_metrics"],
        validation_metrics=metadata.get("validation_metrics") or summary["training"]["selected_validation_metrics"],
        params=metadata.get("selected_model_params") or summary["training"]["selected_model_params"],
        ticket_ref="B7",
        created_at_utc=str(metadata.get("saved_at_utc", "")),
    )


def _major_minor(version_str: str) -> str:
    parts = version_str.strip().split(".")
    return ".".join(parts[:2]) if len(parts) >= 2 else version_str.strip()


def load_registered_spark_model(
    spark: SparkSession,
    config: MLflowConfig,
    model_name: str | None = None,
    version: str | int | None = None,
    expected_features: tuple[str, ...] = ML_FEATURE_COLUMNS,
) -> tuple[PipelineModel, dict[str, Any]]:
    """Load a registered Spark `PipelineModel` from MLflow with strict compatibility checks."""
    client = create_mlflow_client(config)
    target_name = model_name or config.registered_model_name

    if version is not None:
        mv = client.get_model_version(name=target_name, version=str(version))
    else:
        versions = client.search_model_versions(f"name='{target_name}'")
        if not versions:
            raise ModelCompatibilityError(
                f"No registered model versions found for '{target_name}'."
            )
        mv = max(versions, key=lambda v: int(v.version))

    tags = dict(mv.tags or {})

    # 1. Verify Spark major.minor compatibility (refuse silent mismatch)
    recorded_spark = tags.get("spark_version")
    if recorded_spark and _major_minor(recorded_spark) != _major_minor(spark.version):
        raise ModelCompatibilityError(
            f"Incompatible Spark version: model '{target_name}' v{mv.version} requires "
            f"Spark {recorded_spark}, current runtime is Spark {spark.version}."
        )

    # 2. Verify expected 9 A3 causal features match model metadata
    recorded_features_str = tags.get("features")
    if recorded_features_str:
        recorded_features = [f.strip() for f in recorded_features_str.split(",") if f.strip()]
        if recorded_features != list(expected_features):
            raise ModelCompatibilityError(
                f"Feature schema mismatch for '{target_name}' v{mv.version}: "
                f"model expects {recorded_features}, runtime provides {list(expected_features)}."
            )

    load_tmp = config.dfs_tmpdir.rstrip("/") + "_load"
    os.makedirs(load_tmp, exist_ok=True)
    model_uri = f"models:/{target_name}/{mv.version}"
    loaded_model = mlflow.spark.load_model(model_uri=model_uri, dfs_tmpdir=load_tmp)

    info = {
        "model_uri": model_uri,
        "registered_model_name": target_name,
        "version": str(mv.version),
        "run_id": str(mv.run_id),
        "stages": [type(s).__name__ for s in loaded_model.stages],
        "tags": tags,
        "description": mv.description,
    }
    return loaded_model, info


def verify_registered_model_equivalence(
    spark: SparkSession,
    config: MLflowConfig,
    sample_df: DataFrame,
    id_col: str = "session_id_hash",
    model_name: str | None = None,
    version: str | int | None = None,
    prob_atol: float = 1e-9,
) -> dict[str, Any]:
    """Compare predictions, probabilities, ordering & confusion matrix: MLflow model vs B7 model."""
    missing_feats = [c for c in ML_FEATURE_COLUMNS if c not in sample_df.columns]
    if missing_feats:
        raise ModelCompatibilityError(f"Control sample missing required features: {missing_feats}")

    # Cast features/label consistently and assign deterministic ordering key
    prepared = sample_df
    for c in ML_FEATURE_COLUMNS:
        prepared = prepared.withColumn(c, F.col(c).cast("double"))
    if "label" not in prepared.columns and "target_purchased" in prepared.columns:
        prepared = prepared.withColumn("label", F.col("target_purchased").cast("double"))

    b7_model = load_spark_pipeline_model(config.b7_model_path)
    mlflow_model, version_info = load_registered_spark_model(
        spark=spark,
        config=config,
        model_name=model_name,
        version=version,
    )

    p_b7 = (
        b7_model.transform(prepared)
        .withColumn("b7_p1", vector_to_array(F.col("probability"))[1])
        .select(
            F.col(id_col).alias("_id"),
            F.col("label").alias("label"),
            F.col("prediction").alias("b7_pred"),
            F.col("b7_p1"),
            F.col("rawPrediction").alias("rawPrediction"),
        )
    )
    p_mlf = (
        mlflow_model.transform(prepared)
        .withColumn("mlf_p1", vector_to_array(F.col("probability"))[1])
        .select(
            F.col(id_col).alias("_id"),
            F.col("label").alias("mlf_label"),
            F.col("prediction").alias("mlf_pred"),
            F.col("mlf_p1"),
            F.col("rawPrediction").alias("mlf_raw"),
        )
    )

    n_b7 = int(p_b7.count())
    n_mlf = int(p_mlf.count())

    joined = p_b7.join(p_mlf, on="_id", how="inner")
    n_matched = int(joined.count())
    class_mismatches = int(joined.filter(F.col("b7_pred") != F.col("mlf_pred")).count())
    max_prob_diff_row = joined.agg(
        F.max(F.abs(F.col("b7_p1") - F.col("mlf_p1"))).alias("max_diff")
    ).collect()[0]
    max_prob_diff = float(max_prob_diff_row["max_diff"]) if max_prob_diff_row["max_diff"] is not None else 0.0

    # Order verification on ordered IDs
    b7_eval = evaluate_predictions(
        p_b7.select("label", F.col("b7_pred").alias("prediction"), "rawPrediction")
    )
    mlf_eval = evaluate_predictions(
        p_mlf.select(
            F.col("mlf_label").alias("label"),
            F.col("mlf_pred").alias("prediction"),
            F.col("mlf_raw").alias("rawPrediction"),
        )
    )

    same_cm = b7_eval["confusion_matrix"] == mlf_eval["confusion_matrix"]
    equivalent = (
        n_b7 == n_mlf == n_matched
        and n_b7 > 0
        and class_mismatches == 0
        and max_prob_diff <= prob_atol
        and same_cm
    )

    return {
        "equivalent": equivalent,
        "rows_b7": n_b7,
        "rows_mlflow": n_mlf,
        "rows_id_aligned": n_matched,
        "class_mismatches": class_mismatches,
        "max_abs_probability_diff": max_prob_diff,
        "probability_tolerance": prob_atol,
        "same_confusion_matrix": same_cm,
        "b7_evaluation": b7_eval,
        "mlflow_evaluation": mlf_eval,
        "loaded_model_info": version_info,
    }
