"""Great Expectations 0.18.21 & anti-leakage validation suites for Gold tables (B6).

Reuses the Silver GE report generator (`_evaluate_ge_dataset`, `_rec`) to emit
structured JSON and HTML reports under `/opt/lakehouse/gold/quality_reports/`.
"""

from __future__ import annotations

from typing import Any

from great_expectations.dataset import SparkDFDataset
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.lakehouse.gold.aggregations import assign_temporal_split_col
from streaming.lakehouse.gold.config import GoldConfig
from streaming.lakehouse.silver.quality.quality_runner import (
    HEX_64_REGEX,
    _evaluate_ge_dataset,
    _rec,
)


def _check_rate_bounds_and_zero_denom(
    df: DataFrame,
    rate_col: str,
    denom_col: str,
) -> dict[str, Any]:
    """Verify rate is strictly in [0, 1] when denom > 0, and NULL when denom == 0."""
    bad = int(
        df.filter(
            ((F.col(denom_col) == 0) & F.col(rate_col).isNotNull())
            | (
                (F.col(denom_col) > 0)
                & (
                    F.col(rate_col).isNull()
                    | F.isnan(F.col(rate_col))
                    | (F.col(rate_col) < 0.0)
                    | (F.col(rate_col) > 1.0)
                )
            )
        ).count()
    )
    return {
        "expectation": f"expect_rate_valid_and_null_on_zero_denom({rate_col}/{denom_col})",
        "column": rate_col,
        "success": bad == 0,
        "unexpected_count": bad,
    }


def validate_gold_funnel_cube(
    df: DataFrame,
    config: GoldConfig,
    silver_events_df: DataFrame | None = None,
) -> dict[str, Any]:
    """Run Great Expectations + analytical coherence checks on `gold_funnel_cube`."""
    ge_df = SparkDFDataset(df)
    checks: list[dict[str, Any]] = [
        _rec(ge_df.expect_column_values_to_not_be_null("cube_key_hash"), "expect_column_values_to_not_be_null", "cube_key_hash"),
        _rec(ge_df.expect_column_values_to_be_unique("cube_key_hash"), "expect_column_values_to_be_unique", "cube_key_hash"),
        _rec(ge_df.expect_column_values_to_not_be_null("event_date"), "expect_column_values_to_not_be_null", "event_date"),
        _rec(ge_df.expect_column_values_to_be_between("views_count", min_value=0), "expect_column_values_to_be_between", "views_count"),
        _rec(ge_df.expect_column_values_to_be_between("cart_count", min_value=0), "expect_column_values_to_be_between", "cart_count"),
        _rec(ge_df.expect_column_values_to_be_between("purchase_count", min_value=0), "expect_column_values_to_be_between", "purchase_count"),
        _rec(ge_df.expect_column_values_to_be_between("active_sessions", min_value=0), "expect_column_values_to_be_between", "active_sessions"),
        _check_rate_bounds_and_zero_denom(df, "view_to_cart_rate", "sessions_with_view"),
        _check_rate_bounds_and_zero_denom(df, "cart_to_purchase_rate", "sessions_with_cart"),
        _check_rate_bounds_and_zero_denom(df, "conversion_rate", "active_sessions"),
        {
            "expectation": "expect_raw_identifiers_absent",
            "column": "user_id,user_session",
            "success": ("user_id" not in df.columns) and ("user_session" not in df.columns),
            "unexpected_count": int("user_id" in df.columns) + int("user_session" in df.columns),
        },
    ]

    bad_counts = int(
        df.filter(
            (F.col("sessions_with_view") > F.col("active_sessions"))
            | (F.col("sessions_with_cart") > F.col("active_sessions"))
            | (F.col("sessions_with_purchase") > F.col("active_sessions"))
            | (F.col("sessions_view_and_cart") > F.col("sessions_with_view"))
            | (F.col("sessions_cart_and_purchase") > F.col("sessions_with_cart"))
        ).count()
    )
    checks.append(
        {
            "expectation": "expect_session_stage_hierarchy_consistent",
            "column": None,
            "success": bad_counts == 0,
            "unexpected_count": bad_counts,
        }
    )

    if silver_events_df is not None:
        silver_total = int(silver_events_df.filter(F.col("quality_status") == "VALID").count())
        gold_total_row = df.agg(
            F.coalesce(F.sum(F.col("views_count") + F.col("cart_count") + F.col("purchase_count")), F.lit(0)).alias("s")
        ).collect()[0]
        gold_total = int(gold_total_row["s"])
        diff = abs(silver_total - gold_total)
        checks.append(
            {
                "expectation": "expect_event_totals_match_silver_events",
                "column": None,
                "success": diff == 0,
                "unexpected_count": diff,
            }
        )

    return _evaluate_ge_dataset(
        "gold_funnel_cube",
        df,
        checks,
        None,
        config.quality_reports_dir,
    )


def validate_gold_session_features(
    df: DataFrame,
    config: GoldConfig,
) -> dict[str, Any]:
    """Run Great Expectations + anti-leakage + A2/A3 split checks on `gold_session_features`."""
    ge_df = SparkDFDataset(df)
    checks: list[dict[str, Any]] = [
        _rec(ge_df.expect_column_values_to_not_be_null("session_id_hash"), "expect_column_values_to_not_be_null", "session_id_hash"),
        _rec(ge_df.expect_column_values_to_be_unique("session_id_hash"), "expect_column_values_to_be_unique", "session_id_hash"),
        _rec(ge_df.expect_column_values_to_match_regex("user_id_hash", HEX_64_REGEX), "expect_column_values_to_match_regex(hmac64)", "user_id_hash"),
        _rec(ge_df.expect_column_values_to_match_regex("user_session_hash", HEX_64_REGEX), "expect_column_values_to_match_regex(hmac64)", "user_session_hash"),
        _rec(ge_df.expect_column_values_to_be_between("view_count", min_value=0), "expect_column_values_to_be_between", "view_count"),
        _rec(ge_df.expect_column_values_to_be_between("unique_products_viewed", min_value=0), "expect_column_values_to_be_between", "unique_products_viewed"),
        _rec(ge_df.expect_column_values_to_be_between("session_duration", min_value=0.0), "expect_column_values_to_be_between", "session_duration"),
        _rec(ge_df.expect_column_values_to_be_between("average_view_price", min_value=0.0), "expect_column_values_to_be_between", "average_view_price"),
        _rec(ge_df.expect_column_values_to_be_between("total_cart_value", min_value=0.0), "expect_column_values_to_be_between", "total_cart_value"),
        _rec(ge_df.expect_column_values_to_be_between("session_start_hour", min_value=0, max_value=23), "expect_column_values_to_be_between", "session_start_hour"),
        _rec(ge_df.expect_column_values_to_be_between("session_day_of_week", min_value=0, max_value=6), "expect_column_values_to_be_between", "session_day_of_week"),
        _rec(ge_df.expect_column_values_to_be_in_set("has_pre_cart_view", [0, 1]), "expect_column_values_to_be_in_set", "has_pre_cart_view"),
        _rec(ge_df.expect_column_values_to_be_in_set("has_zero_price_cart", [0, 1]), "expect_column_values_to_be_in_set", "has_zero_price_cart"),
        _rec(ge_df.expect_column_values_to_be_in_set("target_purchased", [0, 1]), "expect_column_values_to_be_in_set", "target_purchased"),
        {
            "expectation": "expect_raw_identifiers_absent",
            "column": "user_id,user_session",
            "success": ("user_id" not in df.columns) and ("user_session" not in df.columns),
            "unexpected_count": int("user_id" in df.columns) + int("user_session" in df.columns),
        },
    ]

    # Anti-leakage check: no explanatory feature event after t0
    leaked_rows = int(
        df.filter(
            (F.col("max_feature_event_time") > F.col("t0_first_cart_time"))
            | (F.col("session_start_time") > F.col("t0_first_cart_time"))
        ).count()
    )
    checks.append(
        {
            "expectation": "expect_zero_temporal_leakage_max_feature_ts_lte_t0",
            "column": "max_feature_event_time",
            "success": leaked_rows == 0,
            "unexpected_count": leaked_rows,
        }
    )

    # Horizon & split boundary consistency
    bad_horizon = int(df.filter(F.col("horizon_seconds") != F.lit(config.horizon_seconds)).count())
    checks.append(
        {
            "expectation": f"expect_horizon_seconds_equals_{config.horizon_seconds}",
            "column": "horizon_seconds",
            "success": bad_horizon == 0,
            "unexpected_count": bad_horizon,
        }
    )

    expected_split = assign_temporal_split_col(F.col("t0_first_cart_time"), config)
    bad_splits = int(df.filter(F.col("temporal_split") != expected_split).count())
    checks.append(
        {
            "expectation": "expect_chronological_splits_match_a3_boundaries",
            "column": "temporal_split",
            "success": bad_splits == 0,
            "unexpected_count": bad_splits,
        }
    )

    # Non-finite values check
    bad_num = int(
        df.filter(
            F.isnan("session_duration")
            | F.isnan("average_view_price")
            | F.isnan("total_cart_value")
            | (F.col("unique_products_viewed") > F.col("view_count"))
        ).count()
    )
    checks.append(
        {
            "expectation": "expect_finite_numeric_features_and_unique_lte_views",
            "column": None,
            "success": bad_num == 0,
            "unexpected_count": bad_num,
        }
    )

    return _evaluate_ge_dataset(
        "gold_session_features",
        df,
        checks,
        None,
        config.quality_reports_dir,
    )


def validate_gold_kpi_hourly(
    df: DataFrame,
    config: GoldConfig,
    silver_events_df: DataFrame | None = None,
) -> dict[str, Any]:
    """Run Great Expectations + hourly reconciliation checks on `gold_kpi_hourly`."""
    ge_df = SparkDFDataset(df)
    checks: list[dict[str, Any]] = [
        _rec(ge_df.expect_column_values_to_not_be_null("hour_timestamp"), "expect_column_values_to_not_be_null", "hour_timestamp"),
        _rec(ge_df.expect_column_values_to_be_unique("hour_timestamp"), "expect_column_values_to_be_unique", "hour_timestamp"),
        _rec(ge_df.expect_column_values_to_be_between("views_count", min_value=0), "expect_column_values_to_be_between", "views_count"),
        _rec(ge_df.expect_column_values_to_be_between("cart_count", min_value=0), "expect_column_values_to_be_between", "cart_count"),
        _rec(ge_df.expect_column_values_to_be_between("purchase_count", min_value=0), "expect_column_values_to_be_between", "purchase_count"),
        _rec(ge_df.expect_column_values_to_be_between("active_sessions", min_value=0), "expect_column_values_to_be_between", "active_sessions"),
        _rec(ge_df.expect_column_values_to_be_between("total_purchase_value", min_value=0.0), "expect_column_values_to_be_between", "total_purchase_value"),
        _rec(ge_df.expect_column_values_to_be_between("unique_products_viewed", min_value=0), "expect_column_values_to_be_between", "unique_products_viewed"),
        _check_rate_bounds_and_zero_denom(df, "view_to_cart_rate", "sessions_with_view"),
        _check_rate_bounds_and_zero_denom(df, "cart_to_purchase_rate", "sessions_with_cart"),
        _check_rate_bounds_and_zero_denom(df, "conversion_rate", "active_sessions"),
        {
            "expectation": "expect_raw_identifiers_absent",
            "column": "user_id,user_session",
            "success": ("user_id" not in df.columns) and ("user_session" not in df.columns),
            "unexpected_count": int("user_id" in df.columns) + int("user_session" in df.columns),
        },
    ]

    bad_date = int(df.filter(F.col("event_date") != F.to_date("hour_timestamp")).count())
    checks.append(
        {
            "expectation": "expect_event_date_matches_hour_timestamp",
            "column": "event_date",
            "success": bad_date == 0,
            "unexpected_count": bad_date,
        }
    )

    bad_hier = int(
        df.filter(
            (F.col("sessions_with_view") > F.col("active_sessions"))
            | (F.col("sessions_with_cart") > F.col("active_sessions"))
            | (F.col("converted_sessions") > F.col("active_sessions"))
            | (F.col("sessions_view_and_cart") > F.col("sessions_with_view"))
            | (F.col("sessions_cart_and_purchase") > F.col("sessions_with_cart"))
        ).count()
    )
    checks.append(
        {
            "expectation": "expect_hourly_session_hierarchy_consistent",
            "column": None,
            "success": bad_hier == 0,
            "unexpected_count": bad_hier,
        }
    )

    if silver_events_df is not None:
        silver_valid = silver_events_df.filter(F.col("quality_status") == "VALID")
        s_counts = {
            r["event_type"]: int(r["count"])
            for r in silver_valid.groupBy("event_type").count().collect()
        }
        g_row = df.agg(
            F.coalesce(F.sum("views_count"), F.lit(0)).alias("v"),
            F.coalesce(F.sum("cart_count"), F.lit(0)).alias("c"),
            F.coalesce(F.sum("purchase_count"), F.lit(0)).alias("p"),
        ).collect()[0]
        diff = (
            abs(s_counts.get("view", 0) - int(g_row["v"]))
            + abs(s_counts.get("cart", 0) - int(g_row["c"]))
            + abs(s_counts.get("purchase", 0) - int(g_row["p"]))
        )
        checks.append(
            {
                "expectation": "expect_hourly_counts_match_silver_events",
                "column": None,
                "success": diff == 0,
                "unexpected_count": diff,
            }
        )

    return _evaluate_ge_dataset(
        "gold_kpi_hourly",
        df,
        checks,
        None,
        config.quality_reports_dir,
    )
