"""Great Expectations 0.18.21 validation suites for all 3 Silver Delta tables (B5).

Uses Great Expectations `SparkDFDataset` / `PandasDataset` (0.18.x, compatible with
Python 3.8.10 + Spark 3.5.3) to run real verifiable expectations and emit structured
JSON + HTML quality reports.
"""

from __future__ import annotations

import html
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import great_expectations as gx
from great_expectations.dataset import SparkDFDataset
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.lakehouse.silver.config import ALLOWED_SILVER_EVENT_TYPES, SilverConfig

HEX_64_REGEX = "^[0-9a-f]{64}$"


def _evaluate_ge_dataset(
    table_name: str,
    df: DataFrame,
    ge_checks: list[dict[str, Any]],
    quarantine_path: str | None,
    reports_dir: Path,
) -> dict[str, Any]:
    """Summarize GE results into JSON + HTML reports with exact row counts & pass rate."""
    total_rules = len(ge_checks)
    passed_rules = sum(1 for c in ge_checks if c["success"])
    failed_rules = [c["expectation"] + (f" ({c['column']})" if c.get("column") else "") for c in ge_checks if not c["success"]]
    row_count = int(df.count())
    conformance_pct = round((passed_rules / total_rules) * 100.0, 2) if total_rules > 0 else 0.0

    # Estimate invalid rows as max unexpected count across row-level expectations
    invalid_rows = max((int(c.get("unexpected_count", 0) or 0) for c in ge_checks if not c["success"]), default=0)
    valid_rows = max(0, row_count - invalid_rows)

    report = {
        "table": table_name,
        "engine": f"great_expectations=={gx.__version__}",
        "validated_at_utc": datetime.now(timezone.utc).isoformat(),
        "rows_checked": row_count,
        "valid_rows": valid_rows,
        "invalid_rows": invalid_rows,
        "rules_total": total_rules,
        "rules_passed": passed_rules,
        "rules_failed": failed_rules,
        "conformance_rate_pct": conformance_pct,
        "success": len(failed_rules) == 0,
        "quarantine_location": quarantine_path,
        "expectations": ge_checks,
    }

    reports_dir.mkdir(parents=True, exist_ok=True)
    json_path = reports_dir / f"{table_name}_quality.json"
    html_path = reports_dir / f"{table_name}_quality.html"
    json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    html_path.write_text(_render_html_report(report), encoding="utf-8")
    report["json_report_path"] = str(json_path)
    report["html_report_path"] = str(html_path)
    return report


def _render_html_report(report: dict[str, Any]) -> str:
    badge = "PASS" if report["success"] else "FAIL"
    color = "#15803d" if report["success"] else "#b91c1c"
    rows_html = []
    for c in report["expectations"]:
        st = "OK" if c["success"] else "FAIL"
        rc = "#15803d" if c["success"] else "#b91c1c"
        rows_html.append(
            f"<tr><td>{html.escape(str(c['expectation']))}</td>"
            f"<td>{html.escape(str(c.get('column') or '-'))}</td>"
            f"<td style='color:{rc};font-weight:bold'>{st}</td>"
            f"<td>{html.escape(str(c.get('unexpected_count', 0)))}</td></tr>"
        )
    return (
        "<!DOCTYPE html><html><head><meta charset='utf-8'>"
        f"<title>GE Report - {html.escape(report['table'])}</title>"
        "<style>body{font-family:system-ui,sans-serif;margin:2rem;color:#111}"
        "table{border-collapse:collapse;width:100%;margin-top:1rem}"
        "th,td{border:1px solid #ddd;padding:8px;text-align:left}"
        "th{background:#f3f4f6}</style></head><body>"
        f"<h1>Great Expectations Report: {html.escape(report['table'])} "
        f"<span style='color:{color}'>[{badge}]</span></h1>"
        f"<p><strong>Engine:</strong> {html.escape(report['engine'])} | "
        f"<strong>Validated at:</strong> {html.escape(report['validated_at_utc'])}<br>"
        f"<strong>Rows checked:</strong> {report['rows_checked']} | "
        f"<strong>Conformance:</strong> {report['conformance_rate_pct']}% | "
        f"<strong>Quarantine:</strong> {html.escape(str(report['quarantine_location']))}</p>"
        "<table><thead><tr><th>Expectation</th><th>Column</th><th>Status</th><th>Unexpected</th></tr></thead>"
        f"<tbody>{''.join(rows_html)}</tbody></table></body></html>"
    )


def _rec(res: Any, expectation: str, column: str | None = None) -> dict[str, Any]:
    return {
        "expectation": expectation,
        "column": column,
        "success": bool(res.success),
        "unexpected_count": int(res.result.get("unexpected_count", 0) or 0),
    }


def validate_silver_events(df: DataFrame, config: SilverConfig) -> dict[str, Any]:
    """Run Great Expectations suite on `silver_events`."""
    ge_df = SparkDFDataset(df)
    checks: list[dict[str, Any]] = [
        _rec(ge_df.expect_column_values_to_be_in_set("event_type", list(ALLOWED_SILVER_EVENT_TYPES)), "expect_column_values_to_be_in_set", "event_type"),
        _rec(ge_df.expect_column_values_to_not_be_null("event_time"), "expect_column_values_to_not_be_null", "event_time"),
        _rec(ge_df.expect_column_values_to_not_be_null("product_id"), "expect_column_values_to_not_be_null", "product_id"),
        _rec(ge_df.expect_column_values_to_match_regex("user_id_hash", HEX_64_REGEX), "expect_column_values_to_match_regex(hmac64)", "user_id_hash"),
        _rec(ge_df.expect_column_values_to_match_regex("user_session_hash", HEX_64_REGEX), "expect_column_values_to_match_regex(hmac64)", "user_session_hash"),
        _rec(
            ge_df.expect_column_values_to_be_between("price", min_value=0.01, max_value=config.max_price_inclusive),
            "expect_column_values_to_be_between",
            "price",
        ),
        _rec(ge_df.expect_column_to_not_exist("user_id") if hasattr(ge_df, "expect_column_to_not_exist") else type("R", (), {"success": "user_id" not in df.columns, "result": {}})(), "expect_raw_column_absent", "user_id"),
        {
            "expectation": "expect_raw_column_absent",
            "column": "user_session",
            "success": "user_session" not in df.columns,
            "unexpected_count": 1 if "user_session" in df.columns else 0,
        },
    ]

    # Duplicate triplet check (user_session_hash, product_id, event_time)
    total = int(df.count())
    dup_count = total - int(df.dropDuplicates(["user_session_hash", "product_id", "event_time"]).count())
    checks.append(
        {
            "expectation": "expect_unique_triplet(session_hash,product_id,event_time)",
            "column": None,
            "success": dup_count == 0,
            "unexpected_count": dup_count,
        }
    )

    # Dataset date range check
    out_of_range = int(
        df.filter(
            (F.col("event_time") < F.to_timestamp(F.lit(config.dataset_start_date)))
            | (F.col("event_time") >= F.to_timestamp(F.lit(config.dataset_end_date_exclusive)))
        ).count()
    )
    checks.append(
        {
            "expectation": f"expect_event_time_in_period[{config.dataset_start_date},{config.dataset_end_date_exclusive})",
            "column": "event_time",
            "success": out_of_range == 0,
            "unexpected_count": out_of_range,
        }
    )

    return _evaluate_ge_dataset(
        "silver_events",
        df,
        checks,
        str(config.quarantine_events_path),
        config.quality_reports_dir,
    )


def validate_silver_products(df: DataFrame, config: SilverConfig) -> dict[str, Any]:
    """Run Great Expectations suite on `silver_products`."""
    ge_df = SparkDFDataset(df)
    checks: list[dict[str, Any]] = [
        _rec(ge_df.expect_column_values_to_not_be_null("product_id"), "expect_column_values_to_not_be_null", "product_id"),
        _rec(ge_df.expect_column_values_to_be_unique("product_id"), "expect_column_values_to_be_unique", "product_id"),
    ]

    # Active products must have positive price
    bad_active_price = int(
        df.filter((F.col("is_active") == F.lit(True)) & (F.col("price").isNull() | (F.col("price") <= 0.0))).count()
    )
    checks.append(
        {
            "expectation": "expect_active_products_positive_price",
            "column": "price",
            "success": bad_active_price == 0,
            "unexpected_count": bad_active_price,
        }
    )

    # updated_at >= created_at when both present
    bad_ts = int(
        df.filter(
            F.col("created_at").isNotNull()
            & F.col("updated_at").isNotNull()
            & (F.col("updated_at") < F.col("created_at"))
        ).count()
    )
    checks.append(
        {
            "expectation": "expect_updated_at_gte_created_at",
            "column": "updated_at",
            "success": bad_ts == 0,
            "unexpected_count": bad_ts,
        }
    )

    # Active flag coherence with last_op ('d' => is_active == False, 'c'/'u'/'r' => is_active == True)
    bad_active_flag = int(
        df.filter(
            ((F.col("last_op") == F.lit("d")) & (F.col("is_active") == F.lit(True)))
            | (F.col("last_op").isin("c", "u", "r") & (F.col("is_active") == F.lit(False)))
        ).count()
    )
    checks.append(
        {
            "expectation": "expect_is_active_consistent_with_cdc_op",
            "column": "is_active",
            "success": bad_active_flag == 0,
            "unexpected_count": bad_active_flag,
        }
    )

    return _evaluate_ge_dataset(
        "silver_products",
        df,
        checks,
        str(config.quarantine_products_path),
        config.quality_reports_dir,
    )


def validate_silver_sessions(df: DataFrame, config: SilverConfig) -> dict[str, Any]:
    """Run Great Expectations suite on `silver_sessions`."""
    ge_df = SparkDFDataset(df)
    checks: list[dict[str, Any]] = [
        _rec(ge_df.expect_column_values_to_not_be_null("session_id_hash"), "expect_column_values_to_not_be_null", "session_id_hash"),
        _rec(ge_df.expect_column_values_to_be_unique("session_id_hash"), "expect_column_values_to_be_unique", "session_id_hash"),
        _rec(ge_df.expect_column_values_to_not_be_null("user_id_hash"), "expect_column_values_to_not_be_null", "user_id_hash"),
        _rec(ge_df.expect_column_values_to_be_between("session_duration", min_value=0.0), "expect_column_values_to_be_between", "session_duration"),
        _rec(ge_df.expect_column_values_to_be_between("view_count", min_value=0), "expect_column_values_to_be_between", "view_count"),
        _rec(ge_df.expect_column_values_to_be_between("cart_count", min_value=0), "expect_column_values_to_be_between", "cart_count"),
        _rec(ge_df.expect_column_values_to_be_between("purchase_count", min_value=0), "expect_column_values_to_be_between", "purchase_count"),
    ]

    bad_window = int(df.filter(F.col("session_start_time") > F.col("session_end_time")).count())
    checks.append(
        {
            "expectation": "expect_session_start_lte_end",
            "column": "session_start_time",
            "success": bad_window == 0,
            "unexpected_count": bad_window,
        }
    )

    bad_counts = int(
        df.filter(F.col("event_count") != (F.col("view_count") + F.col("cart_count") + F.col("purchase_count"))).count()
    )
    checks.append(
        {
            "expectation": "expect_event_count_equals_sum_of_types",
            "column": "event_count",
            "success": bad_counts == 0,
            "unexpected_count": bad_counts,
        }
    )

    multi_user_unresolved = int(
        df.groupBy("session_id_hash").agg(F.countDistinct("user_id_hash").alias("nu")).filter("nu > 1").count()
    )
    checks.append(
        {
            "expectation": "expect_zero_unresolved_multi_user_sessions",
            "column": "session_id_hash",
            "success": multi_user_unresolved == 0,
            "unexpected_count": multi_user_unresolved,
        }
    )

    return _evaluate_ge_dataset(
        "silver_sessions",
        df,
        checks,
        None,
        config.quality_reports_dir,
    )
