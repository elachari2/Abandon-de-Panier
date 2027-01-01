"""CLI entrypoint for Delta Lake Bronze Lakehouse (`python3 -m streaming.lakehouse`) (B4)."""

from __future__ import annotations

import argparse
import dataclasses
import json
from pathlib import Path

from streaming.lakehouse.bronze_runner import BronzeLakehouseRunner, install_signal_handlers
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import (
    build_delta_spark_session,
    init_bronze_tables,
    inspect_bronze_tables,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m streaming.lakehouse",
        description="Manage Delta Lake Bronze tables (`bronze_events`, `bronze_products_cdc`).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="Idempotently initialize both Bronze Delta tables.")

    p_status = sub.add_parser("status", help="Inspect Bronze tables, counts, and sample rows.")
    p_status.add_argument("--limit", type=int, default=5)

    p_run = sub.add_parser("run", help="Run Bronze Delta Structured Streaming ingestion.")
    p_run.add_argument("--stream", choices=("events", "cdc", "both"), default="both")
    p_run.add_argument("--mode", choices=("microbatch", "continuous"), default="microbatch")
    p_run.add_argument("--max-offsets-per-trigger", type=int, default=None)
    p_run.add_argument("--timeout-sec", type=float, default=None)
    p_run.add_argument("--lakehouse-root", type=Path, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = DeltaLakeConfig.from_env()

    if args.command == "init":
        spark = build_delta_spark_session(config, with_kafka=False)
        try:
            info = init_bronze_tables(spark, config)
            print(json.dumps({"config": config.to_safe_dict(), "tables": info}, indent=2))
        finally:
            spark.stop()
        return 0

    if args.command == "status":
        spark = build_delta_spark_session(config, with_kafka=False)
        try:
            report = inspect_bronze_tables(spark, config, sample_limit=args.limit)
            print(json.dumps(report, indent=2))
        finally:
            spark.stop()
        return 0

    overrides: dict[str, object] = {}
    if args.max_offsets_per_trigger:
        overrides["max_offsets_per_trigger"] = args.max_offsets_per_trigger
    if args.lakehouse_root:
        overrides["lakehouse_root"] = args.lakehouse_root
    if overrides:
        config = dataclasses.replace(config, **overrides)

    runner = BronzeLakehouseRunner(config=config)
    install_signal_handlers(runner)
    summary = runner.run(
        stream=args.stream,
        available_now=(args.mode == "microbatch"),
        timeout_sec=args.timeout_sec,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
