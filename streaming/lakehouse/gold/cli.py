"""CLI entrypoint for Gold Lakehouse (`python3 -m streaming.lakehouse.gold`) (B6)."""

from __future__ import annotations

import argparse
import json

from streaming.lakehouse.gold.config import GoldConfig
from streaming.lakehouse.gold.gold_runner import GoldLakehouseRunner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m streaming.lakehouse.gold",
        description="Build, recompute, inspect, and validate Gold Delta tables (Ticket B6).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="Run idempotent Silver -> Gold build + Great Expectations.")
    p_run.add_argument("--no-quality", action="store_true", help="Skip Great Expectations validation.")

    p_rec = sub.add_parser("recompute", help="Recompute a targeted UTC time window `[start, end)`.")
    p_rec.add_argument("--start", required=True, help="Inclusive UTC start timestamp (e.g. '2019-10-01 00:00:00').")
    p_rec.add_argument("--end", required=True, help="Exclusive UTC end timestamp (e.g. '2019-10-01 01:00:00').")
    p_rec.add_argument("--no-quality", action="store_true", help="Skip Great Expectations validation.")

    sub.add_parser("status", help="Inspect Gold Delta tables (counts, columns, periods).")
    sub.add_parser("quality", help="Display latest Great Expectations JSON quality reports.")

    p_latest = sub.add_parser("latest", help="Show latest available hourly KPI periods.")
    p_latest.add_argument("--limit", type=int, default=10, help="Maximum periods to display.")

    p_bi = sub.add_parser(
        "export-bi",
        help="Export Delta Gold tables read-only to persistent SQLite serving DB for Superset.",
    )
    p_bi.add_argument("--output", default=None, help="Optional target SQLite file path.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = GoldConfig.from_env()

    if args.command == "quality":
        out = {}
        for name in ("gold_funnel_cube", "gold_session_features", "gold_kpi_hourly"):
            p = config.quality_reports_dir / f"{name}_quality.json"
            out[name] = json.loads(p.read_text(encoding="utf-8")) if p.is_file() else {"exists": False}
        print(json.dumps(out, indent=2))
        return 0

    runner = GoldLakehouseRunner(config=config)
    if args.command == "status":
        print(json.dumps(runner.status(), indent=2, default=str))
        return 0

    if args.command == "latest":
        print(json.dumps(runner.latest_periods(limit=args.limit), indent=2, default=str))
        return 0

    if args.command == "export-bi":
        from pathlib import Path
        from streaming.lakehouse.gold.bi_exporter import export_gold_to_sqlite

        out_path = Path(args.output) if args.output else None
        print(json.dumps(export_gold_to_sqlite(config=config, output_db_path=out_path), indent=2, default=str))
        return 0

    if args.command == "recompute":
        summary = runner.run(
            period_start=args.start,
            period_end=args.end,
            run_quality=not args.no_quality,
        )
        print(json.dumps(summary, indent=2, default=str))
        return 0

    summary = runner.run(run_quality=not args.no_quality)
    print(json.dumps(summary, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
