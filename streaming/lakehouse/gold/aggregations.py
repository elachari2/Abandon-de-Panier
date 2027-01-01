"""Shared Spark aggregation helpers for Gold layer (Ticket B6).

Provides:
- Zero-denominator-safe rate calculation (returns SQL NULL when denominator == 0)
- Unambiguous mapping of `silver_events` to pseudonymized `silver_sessions.session_id_hash`
- Strict A3 chronological split assignment (UTC)
- Period filtering helper for targeted recomputation
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from streaming.lakehouse.gold.config import GoldConfig

RAW_FORBIDDEN_COLUMNS: tuple[str, ...] = ("user_id", "user_session")


def assert_no_raw_identifiers(df: DataFrame, context: str) -> None:
    """Guardrail ensuring raw personal identifiers never enter or leave Gold."""
    leaked = [c for c in RAW_FORBIDDEN_COLUMNS if c in df.columns]
    if leaked:
        raise ValueError(f"Raw personal identifier columns {leaked} forbidden in {context}.")


def safe_rate(numerator: Column, denominator: Column, precision: int = 6) -> Column:
    """Compute numerator / denominator, returning SQL NULL when denominator <= 0 or NULL.

    Never converts uncomputable rates (division by zero) into 0.0.
    """
    return F.when(
        denominator.isNull() | (denominator <= F.lit(0)),
        F.lit(None).cast("double"),
    ).otherwise(
        F.round(numerator.cast("double") / denominator.cast("double"), precision)
    )


def map_events_to_sessions(
    silver_events_df: DataFrame,
    silver_sessions_df: DataFrame,
) -> DataFrame:
    """Attach pseudonymized `session_id_hash` and `session_quality_status` to `silver_events`.

    Matches each event on `(user_id_hash, user_session_hash)` AND its non-overlapping
    inactivity window `[session_start_time, session_end_time]` from `silver_sessions`.
    Filters strictly to `quality_status == 'VALID'` events.
    """
    assert_no_raw_identifiers(silver_events_df, "silver_events input")
    assert_no_raw_identifiers(silver_sessions_df, "silver_sessions input")

    ev = silver_events_df.filter(F.col("quality_status") == F.lit("VALID")).alias("ev")
    ss = silver_sessions_df.select(
        "session_id_hash",
        "user_id_hash",
        "user_session_hash",
        "session_start_time",
        "session_end_time",
        "session_quality_status",
    ).alias("ss")

    joined = ev.join(
        ss,
        on=(
            (F.col("ev.user_id_hash") == F.col("ss.user_id_hash"))
            & (F.col("ev.user_session_hash") == F.col("ss.user_session_hash"))
            & (F.col("ev.event_time") >= F.col("ss.session_start_time"))
            & (F.col("ev.event_time") <= F.col("ss.session_end_time"))
        ),
        how="inner",
    )

    return joined.select(
        F.col("ss.session_id_hash").alias("session_id_hash"),
        F.col("ss.session_quality_status").alias("session_quality_status"),
        F.col("ev.user_id_hash").alias("user_id_hash"),
        F.col("ev.user_session_hash").alias("user_session_hash"),
        F.col("ev.event_time").alias("event_time"),
        F.col("ev.event_type").alias("event_type"),
        F.col("ev.product_id").alias("product_id"),
        F.col("ev.category_id").alias("category_id"),
        F.col("ev.category_code").alias("category_code"),
        F.col("ev.brand").alias("brand"),
        F.col("ev.price").alias("price"),
        F.col("ev.source_partition").alias("source_partition"),
        F.col("ev.source_offset").alias("source_offset"),
    )


def filter_time_window(
    df: DataFrame,
    ts_col: str,
    period_start: str | None = None,
    period_end: str | None = None,
) -> DataFrame:
    """Filter DataFrame to half-open UTC interval `[period_start, period_end)`."""
    out = df
    if period_start is not None:
        out = out.filter(F.col(ts_col) >= F.to_timestamp(F.lit(period_start)))
    if period_end is not None:
        out = out.filter(F.col(ts_col) < F.to_timestamp(F.lit(period_end)))
    return out


def assign_temporal_split_col(t0_col: Column, config: GoldConfig) -> Column:
    """Assign exact Ticket A3 chronological splits based on UTC `t0_first_cart_time`."""
    train_end = F.to_timestamp(F.lit(config.train_end_utc))
    val_end = F.to_timestamp(F.lit(config.validation_end_utc))
    test_end = F.to_timestamp(F.lit(config.test_end_utc))
    return (
        F.when(t0_col < train_end, F.lit("train"))
        .when((t0_col >= train_end) & (t0_col < val_end), F.lit("validation"))
        .when((t0_col >= val_end) & (t0_col < test_end), F.lit("test"))
        .otherwise(F.lit("right_censor_margin"))
    )
