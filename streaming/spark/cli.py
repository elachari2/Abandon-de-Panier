"""CLI entrypoint for Spark Structured Streaming (`python -m streaming.spark`) (B3)."""

from __future__ import annotations

import argparse
import dataclasses
import json
from pathlib import Path

from streaming.spark.config import SparkStreamingConfig
from streaming.spark.runner import SparkStreamingRunner, install_signal_handlers


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m streaming.spark",
        description="Run Spark Structured Streaming consumers for REES46 events and Debezium CDC.",
    )
    parser.add_argument(
        "--stream",
        choices=("events", "cdc", "both"),
        default="both",
        help="Which Kafka stream(s) to consume.",
    )
    parser.add_argument(
        "--mode",
        choices=("microbatch", "continuous"),
        default="microbatch",
        help="microbatch uses trigger(availableNow=True); continuous uses processingTime.",
    )
    parser.add_argument("--bootstrap-servers", type=str, default=None)
    parser.add_argument("--checkpoint-dir", type=Path, default=None)
    parser.add_argument("--max-offsets-per-trigger", type=int, default=None)
    parser.add_argument("--timeout-sec", type=float, default=None)
    parser.add_argument(
        "--publish-dlq",
        action="store_true",
        help="Forward rejected records to ecommerce.dlq.events.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = SparkStreamingConfig.from_env()

    overrides: dict[str, object] = {}
    if args.bootstrap_servers:
        overrides["bootstrap_servers"] = args.bootstrap_servers
    if args.checkpoint_dir:
        overrides["checkpoint_base_dir"] = args.checkpoint_dir
    if args.max_offsets_per_trigger:
        overrides["max_offsets_per_trigger"] = args.max_offsets_per_trigger
    if args.publish_dlq:
        overrides["publish_dlq_to_kafka"] = True
    if overrides:
        config = dataclasses.replace(config, **overrides)

    runner = SparkStreamingRunner(config=config)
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
