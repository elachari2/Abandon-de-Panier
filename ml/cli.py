"""CLI entrypoint for Spark MLlib & MLflow (`python3 -m ml`) (Tickets B7 & B8)."""

from __future__ import annotations

import argparse
import json
import sys

from pyspark.sql import functions as F

from ml.config import MLConfig
from ml.data_loader import load_ml_dataframe
from ml.data_validation import DataValidationError, prepare_ml_splits
from ml.pipeline import SparkMLPipelineRunner
from streaming.lakehouse.delta_tables import build_delta_spark_session


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m ml",
        description="Audit ML sources, run Spark MLlib pipeline (B7), and sync MLflow (B8).",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("audit", help="Audit Gold Delta table and analytics Parquet read-only.")

    p_train = sub.add_parser("train", help="Validate source and train/evaluate 3 Spark MLlib models.")
    p_train.add_argument("--source", required=True, help="Path to validated Delta or Parquet ML dataset.")
    p_train.add_argument("--format", default="auto", choices=("auto", "delta", "parquet"))
    p_train.add_argument("--no-save", action="store_true", help="Do not persist best PipelineModel.")
    p_train.add_argument("--overwrite", action="store_true", help="Explicitly overwrite existing saved model.")
    p_train.add_argument("--log-mlflow", action="store_true", help="Log runs to MLflow Tracking Server (Parcours B).")
    p_train.add_argument("--register-mlflow", action="store_true", help="Register winning model in MLflow Registry.")

    sub.add_parser(
        "mlflow-register-b7",
        help="Parcours A: idempotently log historical B7 runs & register GBTClassifier in MLflow Registry.",
    )

    p_ver = sub.add_parser(
        "mlflow-verify",
        help="Load registered MLflow model and verify strict equivalence against B7 saved model.",
    )
    p_ver.add_argument(
        "--source",
        default="/opt/project/data/processed/session_features_oct2019_spark.parquet",
        help="Parquet/Delta dataset for control sample.",
    )
    p_ver.add_argument("--format", default="parquet", choices=("auto", "delta", "parquet"))
    p_ver.add_argument("--split", default="test", choices=("train", "validation", "test"))
    p_ver.add_argument("--limit", type=int, default=5000, help="Deterministic sample size (0 = full split).")
    p_ver.add_argument("--version", default=None, help="Specific MLflow Registry version (default: latest).")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = MLConfig.from_env()

    if args.command == "audit":
        runner = SparkMLPipelineRunner(config=config)
        report = runner.audit_sources()
        print(json.dumps(report, indent=2, default=str))
        return 0 if report["ready_for_representative_training"] else 2

    if args.command == "mlflow-register-b7":
        from ml.mlflow_config import MLflowConfig
        from ml.mlflow_registry import register_historical_b7_gbt_model
        from ml.mlflow_tracking import register_historical_b7_runs

        mf_cfg = MLflowConfig.from_env()
        track_res = register_historical_b7_runs(mf_cfg)
        gbt_run = next(r for r in track_res["runs"] if r["is_selected"])

        spark = build_delta_spark_session(config.to_delta_config(), with_kafka=False)
        try:
            reg_res = register_historical_b7_gbt_model(
                spark=spark,
                config=mf_cfg,
                gbt_run_id=gbt_run["run_id"],
            )
        finally:
            spark.stop()

        print(json.dumps({"tracking": track_res, "registry": reg_res}, indent=2, default=str))
        return 0

    if args.command == "mlflow-verify":
        from ml.mlflow_config import MLflowConfig
        from ml.mlflow_registry import verify_registered_model_equivalence

        mf_cfg = MLflowConfig.from_env()
        spark = build_delta_spark_session(config.to_delta_config(), with_kafka=False)
        try:
            raw = load_ml_dataframe(spark, args.source, source_format=args.format)
            splits, _ = prepare_ml_splits(raw, config)
            sample = splits[args.split].orderBy(F.col("session_id_hash").asc())
            if args.limit > 0:
                sample = sample.limit(args.limit)
            ver = verify_registered_model_equivalence(
                spark=spark,
                config=mf_cfg,
                sample_df=sample,
                version=args.version,
            )
        finally:
            spark.stop()

        print(json.dumps(ver, indent=2, default=str))
        return 0 if ver["equivalent"] else 1

    runner = SparkMLPipelineRunner(config=config)
    try:
        res = runner.run_training(
            source_path=args.source,
            source_format=args.format,
            save_model=not args.no_save,
            overwrite_model=args.overwrite,
            log_to_mlflow=args.log_mlflow,
            register_in_mlflow=args.register_mlflow,
        )
        print(json.dumps(res, indent=2, default=str))
        return 0
    except DataValidationError as exc:
        print(json.dumps({"status": "BLOCKED_BY_VALIDATION", "error": str(exc)}, indent=2), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
