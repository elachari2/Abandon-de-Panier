"""CLI entrypoint for Silver Lakehouse (`python3 -m streaming.lakehouse.silver`) (B5)."""

from __future__ import annotations

import argparse
import json

from streaming.lakehouse.silver.config import SilverConfig
from streaming.lakehouse.silver.silver_runner import SilverLakehouseRunner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m streaming.lakehouse.silver",
        description="Build and validate Silver Delta tables (`silver_events`, `silver_products`, `silver_sessions`).",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("run", help="Run idempotent Bronze -> Silver build + Great Expectations.")
    sub.add_parser("status", help="Inspect Silver tables and quarantine row counts.")
    sub.add_parser("quality", help="Display latest Great Expectations JSON summaries.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = SilverConfig.from_env()

    if args.command == "quality":
        out = {}
        for name in ("silver_events", "silver_products", "silver_sessions"):
            p = config.quality_reports_dir / f"{name}_quality.json"
            out[name] = json.loads(p.read_text(encoding="utf-8")) if p.is_file() else {"exists": False}
        print(json.dumps(out, indent=2))
        return 0

    runner = SilverLakehouseRunner(config=config)
    if args.command == "status":
        print(json.dumps(runner.status(), indent=2))
        return 0

    summary = runner.run_batch(run_quality=True)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
