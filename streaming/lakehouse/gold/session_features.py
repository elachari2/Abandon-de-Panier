"""Builder for `gold_session_features` Delta table (Ticket B6).

Strictly implements Ticket A2 & A3 causal ML feature engineering in Spark:
- Prediction timestamp: `t0_first_cart_time` = first `cart` event of each eligible session.
- Causal features ONLY use events with `event_time <= t0_first_cart_time` and
  `event_type != 'purchase'` (zero temporal leakage; never uses full-session Silver end time).
- Exact 9 informative A3 `BASE_MODEL_FEATURES` (constant `cart_count` and
  `unique_products_added` at t0 are excluded).
- Target (`H = 7200s`):
  * `target_purchased = 1` iff a `purchase` occurs in `(t0, t0 + H]`.
  * `target_purchased = 0` iff no such purchase AND `T_max - t0 >= H`.
  * Right-censored negative sessions (`target == 0` and `T_max - t0 < H`) are excluded.
  * Purchases at `t <= t0` are ignored; late purchases (`t > t0 + H`) do not make target=1.
- Multi-user sessions (`MULTI_USER_SPLIT`) are excluded by default (Ticket A3).
- Strictly pseudonymized identifiers (`session_id_hash`, `user_id_hash`, `user_session_hash`).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streaming.lakehouse.gold.aggregations import (
    assert_no_raw_identifiers,
    assign_temporal_split_col,
    filter_time_window,
    map_events_to_sessions,
)
from streaming.lakehouse.gold.config import GoldConfig

GOLD_SESSION_FEATURES_SCHEMA = StructType(
    [
        # Pseudonymized keys (no raw user_id / user_session)
        StructField("session_id_hash", StringType(), False),
        StructField("user_id_hash", StringType(), False),
        StructField("user_session_hash", StringType(), False),
        # Temporal metadata (UTC)
        StructField("session_start_time", TimestampType(), False),
        StructField("t0_first_cart_time", TimestampType(), False),
        StructField("t0_date", DateType(), False),
        StructField("temporal_split", StringType(), False),
        StructField("max_feature_event_time", TimestampType(), False),
        # 9 validated A3 causal explanatory features (strictly <= t0, excluding purchase)
        StructField("view_count", IntegerType(), False),
        StructField("unique_products_viewed", IntegerType(), False),
        StructField("session_duration", DoubleType(), False),
        StructField("average_view_price", DoubleType(), False),
        StructField("total_cart_value", DoubleType(), False),
        StructField("session_start_hour", IntegerType(), False),
        StructField("session_day_of_week", IntegerType(), False),
        StructField("has_pre_cart_view", IntegerType(), False),
        StructField("has_zero_price_cart", IntegerType(), False),
        # Target & audit metadata
        StructField("target_purchased", IntegerType(), False),
        StructField("horizon_seconds", IntegerType(), False),
        StructField("processing_timestamp", TimestampType(), False),
    ]
)


def build_gold_session_features(
    silver_events_df: DataFrame,
    silver_sessions_df: DataFrame,
    config: GoldConfig,
    period_start: str | None = None,
    period_end: str | None = None,
    observation_t_max_utc: str | None = None,
) -> tuple[DataFrame, dict[str, object]]:
    """Build leak-free causal `gold_session_features` strictly from Silver tables."""
    mapped = map_events_to_sessions(silver_events_df, silver_sessions_df)

    # Determine global observation end T_max BEFORE any period filtering on t0
    if observation_t_max_utc is not None:
        t_max_row = mapped.sparkSession.sql(
            f"SELECT CAST(TIMESTAMP '{observation_t_max_utc}' AS LONG) AS tmax"
        ).collect()[0]
        t_max_epoch = int(t_max_row["tmax"])
    else:
        t_max_val = mapped.agg(F.max(F.col("event_time").cast("long")).alias("tmax")).collect()[0]["tmax"]
        if t_max_val is None:
            empty = mapped.sparkSession.createDataFrame([], schema=GOLD_SESSION_FEATURES_SCHEMA)
            return empty, {
                "initial_cart_sessions": 0,
                "multi_user_sessions_excluded": 0,
                "censored_sessions_excluded": 0,
                "gold_session_features_rows": 0,
                "positive_target_count": 0,
                "negative_target_count": 0,
                "horizon_seconds": config.horizon_seconds,
            }
        t_max_epoch = int(t_max_val)

    # Count multi-user sessions with cart before exclusion
    cart_events_all = mapped.filter(F.col("event_type") == F.lit("cart"))
    multi_user_cart_count = int(
        cart_events_all.filter(F.col("session_quality_status") == F.lit("MULTI_USER_SPLIT"))
        .select("session_id_hash")
        .distinct()
        .count()
    )

    if config.exclude_multi_user_sessions:
        eligible_events = mapped.filter(F.col("session_quality_status") == F.lit("VALID"))
    else:
        eligible_events = mapped

    # t0 = first cart timestamp per session_id_hash
    first_cart_df = (
        eligible_events.filter(F.col("event_type") == F.lit("cart"))
        .groupBy("session_id_hash", "user_id_hash", "user_session_hash")
        .agg(F.min("event_time").alias("t0_first_cart_time"))
    )

    # Optional targeted period filter applies strictly to t0_first_cart_time
    # (all events before t0 and up to t0 + H remain visible via join with eligible_events)
    first_cart_df = filter_time_window(first_cart_df, "t0_first_cart_time", period_start, period_end)

    initial_cart_sessions = int(first_cart_df.count())
    if initial_cart_sessions == 0:
        empty = mapped.sparkSession.createDataFrame([], schema=GOLD_SESSION_FEATURES_SCHEMA)
        return empty, {
            "initial_cart_sessions": 0,
            "multi_user_sessions_excluded": multi_user_cart_count if config.exclude_multi_user_sessions else 0,
            "censored_sessions_excluded": 0,
            "gold_session_features_rows": 0,
            "positive_target_count": 0,
            "negative_target_count": 0,
            "horizon_seconds": config.horizon_seconds,
        }

    session_events = eligible_events.join(
        first_cart_df.select("session_id_hash", "t0_first_cart_time"),
        on="session_id_hash",
        how="inner",
    )

    # 1) STRICTLY CAUSAL FEATURES: event_time <= t0 AND event_type != 'purchase'
    causal_events = session_events.filter(
        (F.col("event_time") <= F.col("t0_first_cart_time"))
        & (F.col("event_type") != F.lit("purchase"))
    )

    causal_agg = causal_events.groupBy("session_id_hash").agg(
        F.min("event_time").alias("session_start_time"),
        F.max("event_time").alias("max_feature_event_time"),
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast("int").alias("view_count"),
        F.countDistinct(
            F.when(F.col("event_type") == "view", F.col("product_id"))
        )
        .cast("int")
        .alias("unique_products_viewed"),
        F.avg(F.when(F.col("event_type") == "view", F.col("price"))).alias("_raw_avg_view_price"),
        F.round(
            F.coalesce(
                F.sum(F.when(F.col("event_type") == "cart", F.col("price")).otherwise(0.0)),
                F.lit(0.0),
            ),
            2,
        ).alias("total_cart_value"),
        F.max(
            F.when((F.col("event_type") == "cart") & (F.col("price") == 0.0), 1).otherwise(0)
        )
        .cast("int")
        .alias("has_zero_price_cart"),
    )

    # 2) TARGET (H = 7200s): strict window t0 < purchase_time <= t0 + H
    horizon_sec = int(config.horizon_seconds)
    ev_epoch = F.col("event_time").cast("long")
    t0_epoch = F.col("t0_first_cart_time").cast("long")

    target_agg = (
        session_events.filter(
            (F.col("event_type") == F.lit("purchase"))
            & (ev_epoch > t0_epoch)
            & (ev_epoch <= t0_epoch + F.lit(horizon_sec))
        )
        .groupBy("session_id_hash")
        .agg(F.lit(1).cast("int").alias("_has_target_purchase"))
    )

    combined = (
        first_cart_df.join(causal_agg, on="session_id_hash", how="inner")
        .join(target_agg, on="session_id_hash", how="left")
        .withColumn(
            "target_purchased",
            F.coalesce(F.col("_has_target_purchase"), F.lit(0)).cast("int"),
        )
        .withColumn(
            "_obs_window_sec",
            F.lit(t_max_epoch).cast("long") - F.col("t0_first_cart_time").cast("long"),
        )
        .withColumn(
            "_is_right_censored_negative",
            (F.col("target_purchased") == F.lit(0)) & (F.col("_obs_window_sec") < F.lit(horizon_sec)),
        )
    )

    censored_count = int(combined.filter(F.col("_is_right_censored_negative")).count())
    if config.exclude_right_censored_negatives:
        filtered = combined.filter(~F.col("_is_right_censored_negative"))
    else:
        filtered = combined

    avg_view_expr = (
        F.round(F.coalesce(F.col("_raw_avg_view_price"), F.lit(0.0)), 6)
        if config.impute_missing_view_price
        else F.round(F.col("_raw_avg_view_price"), 6)
    )

    features_df = (
        filtered.withColumn(
            "session_duration",
            F.greatest(
                F.lit(0.0),
                (
                    F.col("t0_first_cart_time").cast("long")
                    - F.col("session_start_time").cast("long")
                ).cast("double"),
            ),
        )
        .withColumn("average_view_price", avg_view_expr.cast("double"))
        .withColumn("session_start_hour", F.hour("session_start_time").cast("int"))
        .withColumn(
            # 0=Monday..6=Sunday UTC matching A2/A3 pandas weekday convention
            "session_day_of_week",
            ((F.dayofweek("session_start_time") + F.lit(5)) % F.lit(7)).cast("int"),
        )
        .withColumn(
            "has_pre_cart_view",
            F.when(F.col("view_count") > 0, F.lit(1)).otherwise(F.lit(0)).cast("int"),
        )
        .withColumn("t0_date", F.to_date("t0_first_cart_time"))
        .withColumn("temporal_split", assign_temporal_split_col(F.col("t0_first_cart_time"), config))
        .withColumn("horizon_seconds", F.lit(horizon_sec).cast("int"))
        .withColumn("processing_timestamp", F.current_timestamp())
        .select(
            "session_id_hash",
            "user_id_hash",
            "user_session_hash",
            "session_start_time",
            "t0_first_cart_time",
            "t0_date",
            "temporal_split",
            "max_feature_event_time",
            "view_count",
            "unique_products_viewed",
            "session_duration",
            "average_view_price",
            "total_cart_value",
            "session_start_hour",
            "session_day_of_week",
            "has_pre_cart_view",
            "has_zero_price_cart",
            "target_purchased",
            "horizon_seconds",
            "processing_timestamp",
        )
    )

    assert_no_raw_identifiers(features_df, "gold_session_features")

    final_rows = int(features_df.count())
    pos_count = int(features_df.filter(F.col("target_purchased") == 1).count())
    neg_count = final_rows - pos_count
    split_counts = {
        r["temporal_split"]: int(r["count"])
        for r in features_df.groupBy("temporal_split").count().collect()
    }

    metrics: dict[str, object] = {
        "initial_cart_sessions": initial_cart_sessions,
        "multi_user_sessions_excluded": multi_user_cart_count if config.exclude_multi_user_sessions else 0,
        "censored_sessions_excluded": censored_count if config.exclude_right_censored_negatives else 0,
        "gold_session_features_rows": final_rows,
        "positive_target_count": pos_count,
        "negative_target_count": neg_count,
        "split_counts": split_counts,
        "horizon_seconds": horizon_sec,
    }
    return features_df, metrics
