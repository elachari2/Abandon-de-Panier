"""Read-only Spark/Lakehouse/ML inspection CLI executed inside `panier-abandon-spark-b3` (B9).

Strictly read-only:
- NEVER modifies B3 or B4 checkpoints.
- NEVER modifies Bronze, Silver, Gold, or B7 model files.
- NEVER consumes Kafka messages or retrains models.
- Outputs a single clean JSON object to stdout (zero PII, zero secrets).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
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

RAW_PII_COLUMNS: tuple[str, ...] = ("user_id", "user_session")


def _read_latest_offset_file(offsets_dir: Path) -> dict[str, Any]:
    if not offsets_dir.is_dir():
        return {"exists": False, "path": str(offsets_dir)}
    numeric_files = sorted(
        [p for p in offsets_dir.iterdir() if p.is_file() and p.name.isdigit()],
        key=lambda p: int(p.name),
    )
    if not numeric_files:
        return {"exists": True, "path": str(offsets_dir), "batches_found": 0}
    latest = numeric_files[-1]
    lines = [ln.strip() for ln in latest.read_text(encoding="utf-8").splitlines() if ln.strip()]
    meta = json.loads(lines[1]) if len(lines) >= 2 else {}
    offsets = json.loads(lines[2]) if len(lines) >= 3 else {}
    return {
        "exists": True,
        "path": str(latest),
        "latest_batch_id": int(latest.name),
        "batch_timestamp_ms": meta.get("batchTimestampMs"),
        "offsets": offsets,
    }


def cmd_checkpoints(project_root: Path, lakehouse_root: Path) -> dict[str, Any]:
    """Read-only inspection of B3 and B4 Structured Streaming checkpoints."""
    result = {
        "b3_raw_events": _read_latest_offset_file(project_root / "checkpoints" / "spark" / "raw_events" / "offsets"),
        "b3_products_cdc": _read_latest_offset_file(project_root / "checkpoints" / "spark" / "products_cdc" / "offsets"),
        "b4_bronze_events": _read_latest_offset_file(lakehouse_root / "checkpoints" / "bronze_events" / "offsets"),
        "b4_bronze_products_cdc": _read_latest_offset_file(lakehouse_root / "checkpoints" / "bronze_products_cdc" / "offsets"),
    }
    all_present = all(
        item.get("exists") and item.get("latest_batch_id") is not None
        for item in result.values()
    )
    return {"all_checkpoints_intact": all_present, "checkpoints": result}


def cmd_silver_integrity() -> dict[str, Any]:
    """Read-only privacy, temporal coherence, multi-user, quarantine & GE audit of Silver."""
    from pyspark.sql import functions as F

    from streaming.lakehouse.delta_tables import build_delta_spark_session, is_delta_table
    from streaming.lakehouse.silver.config import SilverConfig

    cfg = SilverConfig.from_env()
    spark = build_delta_spark_session(cfg.to_delta_config(), with_kafka=False)
    try:
        ev_df = spark.read.format("delta").load(str(cfg.silver_events_path))
        prod_df = spark.read.format("delta").load(str(cfg.silver_products_path))
        sess_df = spark.read.format("delta").load(str(cfg.silver_sessions_path))

        ev_raw_pii = [c for c in RAW_PII_COLUMNS if c in ev_df.columns]
        sess_raw_pii = [c for c in RAW_PII_COLUMNS if c in sess_df.columns]

        ev_count = int(ev_df.count())
        prod_count = int(prod_df.count())
        sess_count = int(sess_df.count())

        null_event_time = int(ev_df.filter(F.col("event_time").isNull()).count())
        invalid_sess_window = int(
            sess_df.filter(F.col("session_start_time") > F.col("session_end_time")).count()
        )
        multi_user_sessions = (
            int(sess_df.filter(F.col("is_multi_user_session") == F.lit(True)).count())
            if "is_multi_user_session" in sess_df.columns
            else 0
        )

        q_ev = (
            int(spark.read.format("delta").load(str(cfg.quarantine_events_path)).count())
            if is_delta_table(cfg.quarantine_events_path)
            else 0
        )
        q_prod = (
            int(spark.read.format("delta").load(str(cfg.quarantine_products_path)).count())
            if is_delta_table(cfg.quarantine_products_path)
            else 0
        )

        ge_summary: dict[str, Any] = {}
        all_ge_ok = True
        for name in ("silver_events", "silver_products", "silver_sessions"):
            rep = cfg.quality_reports_dir / f"{name}_quality.json"
            if rep.is_file():
                data = json.loads(rep.read_text(encoding="utf-8"))
                ok = bool(data.get("success", False))
                all_ge_ok = all_ge_ok and ok
                ge_summary[name] = {
                    "success": ok,
                    "conformance_rate_pct": data.get("conformance_rate_pct"),
                    "rules_passed": data.get("rules_passed"),
                    "rules_total": data.get("rules_total"),
                }
            else:
                all_ge_ok = False
                ge_summary[name] = {"success": False, "exists": False}

        passed = (
            not ev_raw_pii
            and not sess_raw_pii
            and ev_count > 0
            and sess_count > 0
            and null_event_time == 0
            and invalid_sess_window == 0
            and all_ge_ok
        )
        return {
            "passed": passed,
            "row_counts": {
                "silver_events": ev_count,
                "silver_products": prod_count,
                "silver_sessions": sess_count,
                "quarantine_events": q_ev,
                "quarantine_products": q_prod,
            },
            "privacy": {
                "silver_events_raw_pii_columns": ev_raw_pii,
                "silver_sessions_raw_pii_columns": sess_raw_pii,
                "pseudonymized_columns_present": (
                    "user_id_hash" in ev_df.columns and "user_session_hash" in ev_df.columns
                ),
            },
            "temporal_coherence": {
                "null_event_time_count": null_event_time,
                "invalid_session_window_count": invalid_sess_window,
            },
            "multi_user_sessions_flagged": multi_user_sessions,
            "great_expectations": ge_summary,
        }
    finally:
        spark.stop()


def cmd_ml_dataset(dataset_path: Path) -> dict[str, Any]:
    """Read-only validation of the A2/A3 ML Parquet dataset without training."""
    if not dataset_path.is_file():
        return {"exists": False, "is_valid": False, "path": str(dataset_path)}

    from ml.config import MLConfig
    from ml.data_loader import load_ml_dataframe
    from ml.data_validation import validate_ml_dataset
    from streaming.lakehouse.delta_tables import build_delta_spark_session

    cfg = MLConfig.from_env()
    spark = build_delta_spark_session(cfg.to_delta_config(), with_kafka=False)
    try:
        df = load_ml_dataframe(spark, dataset_path, source_format="parquet")
        val = validate_ml_dataset(df, cfg)
        features_present = [c for c in EXPECTED_A3_FEATURES if c in df.columns]
        return {
            "exists": True,
            "path": str(dataset_path),
            "size_bytes": int(dataset_path.stat().st_size),
            "is_valid": val.is_valid,
            "errors": val.errors,
            "warnings": val.warnings,
            "features_expected_count": len(EXPECTED_A3_FEATURES),
            "features_present_count": len(features_present),
            "all_9_a3_features_present": features_present == list(EXPECTED_A3_FEATURES),
            "stats": val.stats,
        }
    finally:
        spark.stop()


def cmd_b7_model(lakehouse_root: Path) -> dict[str, Any]:
    """Read-only verification of the persisted B7 Spark MLlib model and reports."""
    model_dir = lakehouse_root / "models" / "spark_mllib" / "best_pipeline_model"
    meta_path = lakehouse_root / "models" / "spark_mllib" / "best_pipeline_model_metadata.json"
    summary_path = lakehouse_root / "models" / "spark_mllib" / "reports" / "b7_training_summary.json"

    model_ok = (model_dir / "metadata").is_dir() and (model_dir / "stages").is_dir()
    meta_ok = meta_path.is_file()
    summary_ok = summary_path.is_file()

    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_ok else {}
    test_m = meta.get("test_metrics") or {}
    val_m = meta.get("validation_metrics") or {}

    return {
        "valid": model_ok and meta_ok and summary_ok and meta.get("selected_model_family") == "GBTClassifier",
        "model_dir_exists": model_ok,
        "metadata_exists": meta_ok,
        "summary_exists": summary_ok,
        "selected_model_name": meta.get("selected_model_name"),
        "selected_model_family": meta.get("selected_model_family"),
        "spark_version": meta.get("spark_version"),
        "saved_at_utc": meta.get("saved_at_utc"),
        "features": meta.get("features"),
        "horizon_seconds": meta.get("horizon_seconds"),
        "validation_roc_auc": val_m.get("roc_auc"),
        "test_roc_auc": test_m.get("roc_auc"),
        "test_pr_auc": test_m.get("pr_auc"),
        "test_accuracy": test_m.get("accuracy"),
        "test_f1_score": test_m.get("f1_score"),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only Spark/Lakehouse/ML checks for Airflow (B9).")
    parser.add_argument("check", choices=("checkpoints", "silver-integrity", "ml-dataset", "b7-model"))
    parser.add_argument("--project-root", default="/opt/project")
    parser.add_argument("--lakehouse-root", default="/opt/lakehouse")
    parser.add_argument(
        "--dataset-path",
        default="/opt/project/data/processed/session_features_oct2019_spark.parquet",
    )
    args = parser.parse_args(argv)

    if args.check == "checkpoints":
        out = cmd_checkpoints(Path(args.project_root), Path(args.lakehouse_root))
        rc = 0 if out["all_checkpoints_intact"] else 1
    elif args.check == "silver-integrity":
        out = cmd_silver_integrity()
        rc = 0 if out["passed"] else 1
    elif args.check == "ml-dataset":
        out = cmd_ml_dataset(Path(args.dataset_path))
        rc = 0 if (out.get("is_valid") and out.get("all_9_a3_features_present")) else 1
    else:
        out = cmd_b7_model(Path(args.lakehouse_root))
        rc = 0 if out["valid"] else 1

    print(json.dumps(out, indent=2, default=str))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
