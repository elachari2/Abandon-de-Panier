"""Inactivity-window sessionization for `silver_sessions` (Ticket B5).

Splits sessions by `(user_id_hash, user_session_hash)` AND inactivity gap >= threshold
(default 1800s = 30 min, justified by A1-A3 cart-purchase delay analysis covering 99.28%
of conversions). Never merges two distinct users into the same session and flags any
raw `user_session_hash` shared across multiple `user_id_hash` values.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def build_silver_sessions(
    silver_events_df: DataFrame,
    inactivity_timeout_seconds: int = 1800,
    hmac_secret: bytes | None = None,
) -> tuple[DataFrame, dict[str, int]]:
    """Build `silver_sessions` strictly from pseudonymized `silver_events`."""
    # Detect raw user_session_hash shared across multiple distinct user_id_hash values
    multi_user_sessions = (
        silver_events_df.groupBy("user_session_hash")
        .agg(F.countDistinct("user_id_hash").alias("_distinct_users"))
        .withColumn("is_multi_user_raw_session", F.col("_distinct_users") > 1)
        .drop("_distinct_users")
    )
    multi_user_count = int(multi_user_sessions.filter(F.col("is_multi_user_raw_session")).count())

    joined = silver_events_df.join(multi_user_sessions, on="user_session_hash", how="left")

    # Partition by (user_id_hash, user_session_hash) so two users NEVER merge into one session!
    ev_window = Window.partitionBy("user_id_hash", "user_session_hash").orderBy(
        F.col("event_time").asc(),
        F.col("source_partition").asc(),
        F.col("source_offset").asc(),
    )

    sequenced = (
        joined.withColumn("_prev_time", F.lag("event_time").over(ev_window))
        .withColumn(
            "_gap_seconds",
            F.when(
                F.col("_prev_time").isNull(),
                F.lit(0),
            ).otherwise(
                F.col("event_time").cast("long") - F.col("_prev_time").cast("long")
            ),
        )
        .withColumn(
            "_is_new_session",
            F.when(
                F.col("_prev_time").isNull()
                | (F.col("_gap_seconds") > F.lit(inactivity_timeout_seconds)),
                F.lit(1),
            ).otherwise(F.lit(0)),
        )
        .withColumn("_sub_session_idx", F.sum("_is_new_session").over(ev_window))
        .withColumn(
            "session_id_hash",
            F.sha2(
                F.concat_ws(
                    ":",
                    F.col("user_id_hash"),
                    F.col("user_session_hash"),
                    F.col("_sub_session_idx").cast("string"),
                ),
                256,
            ),
        )
    )

    # Aggregate foundational session indicators (NO final ML predictive features — reserved for B6!)
    sessions_df = (
        sequenced.groupBy("session_id_hash", "user_id_hash", "user_session_hash")
        .agg(
            F.min("event_time").alias("session_start_time"),
            F.max("event_time").alias("session_end_time"),
            F.count("*").cast("bigint").alias("event_count"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast("bigint").alias("view_count"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).cast("bigint").alias("cart_count"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).cast("bigint").alias("purchase_count"),
            F.countDistinct(
                F.when(F.col("event_type") == "view", F.col("product_id"))
            ).cast("bigint").alias("unique_products_viewed"),
            F.round(
                F.coalesce(
                    F.sum(F.when(F.col("event_type") == "cart", F.col("price")).otherwise(0.0)),
                    F.lit(0.0),
                ),
                2,
            ).alias("total_cart_value"),
            F.max(F.col("is_multi_user_raw_session").cast("int")).alias("_has_multi_user"),
        )
        .withColumn(
            "session_duration",
            (F.col("session_end_time").cast("long") - F.col("session_start_time").cast("long")).cast("double"),
        )
        .withColumn("session_start_hour", F.hour("session_start_time").cast("int"))
        .withColumn(
            # ISO-like 0=Monday..6=Sunday matching A2/pandas convention
            "session_day_of_week",
            ((F.dayofweek("session_start_time") + F.lit(5)) % F.lit(7)).cast("int"),
        )
        .withColumn(
            "session_quality_status",
            F.when(F.col("_has_multi_user") == 1, F.lit("MULTI_USER_SPLIT")).otherwise(F.lit("VALID")),
        )
        .withColumn("processing_timestamp", F.current_timestamp())
        .select(
            "session_id_hash",
            "user_id_hash",
            "user_session_hash",
            "session_start_time",
            "session_end_time",
            "session_duration",
            "event_count",
            "view_count",
            "cart_count",
            "purchase_count",
            "unique_products_viewed",
            "total_cart_value",
            "session_start_hour",
            "session_day_of_week",
            "session_quality_status",
            "processing_timestamp",
        )
    )

    total_sessions = int(sessions_df.count())
    metrics = {
        "silver_sessions_rows": total_sessions,
        "multi_user_raw_sessions_detected": multi_user_count,
        "inactivity_timeout_seconds": int(inactivity_timeout_seconds),
    }
    return sessions_df, metrics
