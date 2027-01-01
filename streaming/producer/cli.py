"""CLI entrypoint for the modular REES46 -> Kafka producer (Ticket B1)."""

from __future__ import annotations

import argparse
import dataclasses
import json
import signal
from pathlib import Path

from streaming.producer.config import ProducerConfig
from streaming.producer.kafka_client import KafkaConnectionError
from streaming.producer.runner import REES46StreamProducer


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m streaming.producer",
        description="Stream raw REES46 CSV events into Apache Kafka by bounded-memory chunks.",
    )
    parser.add_argument(
        "--mode",
        choices=("test", "sample", "full"),
        default="test",
        help="Execution mode: test (limited events), sample (N chunks), full (entire CSV).",
    )
    parser.add_argument("--csv-path", type=Path, default=None, help="Path to REES46 CSV file.")
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Max rows to read in test mode (default: 100) or optional cap in sample mode.",
    )
    parser.add_argument(
        "--max-chunks",
        type=int,
        default=None,
        help="Number of chunks to process in sample mode (default: 1).",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=None,
        help="Override KAFKA_CHUNK_SIZE.",
    )
    parser.add_argument("--topic", type=str, default=None, help="Override KAFKA_TOPIC.")
    parser.add_argument(
        "--reject-file",
        type=Path,
        default=None,
        help="Override PRODUCER_REJECT_FILE (JSONL).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and serialize without publishing to Kafka.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = ProducerConfig.from_env()

    overrides: dict[str, object] = {}
    if args.chunk_size is not None:
        overrides["chunk_size"] = args.chunk_size
    if args.topic is not None:
        overrides["topic"] = args.topic
    if args.reject_file is not None:
        overrides["reject_file"] = args.reject_file
    if overrides:
        config = dataclasses.replace(config, **overrides)

    runner = REES46StreamProducer(config=config, dry_run=args.dry_run)
    signal.signal(signal.SIGINT, runner.request_stop)
    signal.signal(signal.SIGTERM, runner.request_stop)

    try:
        metrics = runner.run(
            csv_path=args.csv_path,
            mode=args.mode,
            limit=args.limit,
            max_chunks=args.max_chunks,
        )
    except KafkaConnectionError as exc:
        print(json.dumps({"error": "kafka_unavailable", "detail": str(exc)}, indent=2))
        return 2
    except Exception as exc:
        print(json.dumps({"error": type(exc).__name__, "detail": str(exc)}, indent=2))
        return 1

    print(json.dumps(metrics.to_dict(), indent=2))
    return 0 if metrics.kafka_errors == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
