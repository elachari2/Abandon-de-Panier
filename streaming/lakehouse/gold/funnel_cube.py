"""Builder for `gold_funnel_cube` Delta table (Ticket B6).

Grain: 1 row per `(event_date, event_hour, category_code, brand)` (UTC event-hour).
- Uses only real REES46 events (`view`, `cart`, `purchase`); never invents `remove_from_cart`.
- Preserves nullable `category_code` and `brand` without fabricating values; exposes a
  deterministic non-null `cube_key_hash` primary key for idempotent MERGE and GE checks.
- Funnel rates are strictly computed on session progressions within the slice so every
  calculable rate is mathematically guaranteed in `[0, 1]` and `NULL` when denominator is 0.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streaming.lakehouse.gold.aggregations import (
    assert_no_raw_identifiers,
    filter_time_window,
    map_events_to_sessions,
    safe_rate,
)

GOLD_FUNNEL_CUBE_SCHEMA = StructType(
    [
        StructField("cube_key_hash", StringType(), False),
        StructField("event_date", DateType(), False),
        StructField("event_hour", IntegerType(), False),
        StructField("hour_timestamp", TimestampType(), False),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("views_count", LongType(), False),
        StructField("cart_count", LongType(), False),
        StructField("purchase_count", LongType(), False),
        StructField("active_sessions", LongType(), False),
        StructField("sessions_with_view", LongType(), False),
        StructField("sessions_with_cart", LongType(), False),
        StructField("sessions_with_purchase", LongType(), False),
        StructField("sessions_view_and_cart", LongType(), False),
        StructField("sessions_cart_and_purchase", LongType(), False),
        StructField("view_to_cart_rate", DoubleType(), True),
        StructField("cart_to_purchase_rate", DoubleType(), True),
        StructField("conversion_rate", DoubleType(), True),
        StructField("processing_timestamp", TimestampType(), False),
    ]
)


def build_gold_funnel_cube(
    silver_events_df: DataFrame,
    silver_sessions_df: DataFrame,
    period_start: str | None = None,
    period_end: str | None = None,
) -> tuple[DataFrame, dict[str, int]]:
    """Build `gold_funnel_cube` at atomic grain `(event_date, event_hour, category_code, brand)`."""
    mapped = map_events_to_sessions(silver_events_df, silver_sessions_df)
    scoped = filter_time_window(mapped, "event_time", period_start, period_end)

    enriched = (
        scoped.withColumn("hour_timestamp", F.date_trunc("hour", F.col("event_time")))
        .withColumn("event_date", F.to_date(F.col("hour_timestamp")))
        .withColumn("event_hour", F.hour(F.col("hour_timestamp")).cast("int"))
    )

    # First aggregate per (slice, session_id_hash) so cross-stage session indicators
    # (`has_view AND has_cart`, `has_cart AND has_purchase`) are exact without double counting.
    per_session_slice = enriched.groupBy(
        "event_date",
        "event_hour",
        "hour_timestamp",
        "category_code",
        "brand",
        "session_id_hash",
    ).agg(
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast("bigint").alias("_views"),
        F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).cast("bigint").alias("_carts"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).cast("bigint").alias("_purchases"),
    )

    cube_df = (
        per_session_slice.groupBy(
            "event_date",
            "event_hour",
            "hour_timestamp",
            "category_code",
            "brand",
        )
        .agg(
            F.sum("_views").cast("bigint").alias("views_count"),
            F.sum("_carts").cast("bigint").alias("cart_count"),
            F.sum("_purchases").cast("bigint").alias("purchase_count"),
            F.count("*").cast("bigint").alias("active_sessions"),
            F.sum(F.when(F.col("_views") > 0, 1).otherwise(0)).cast("bigint").alias("sessions_with_view"),
            F.sum(F.when(F.col("_carts") > 0, 1).otherwise(0)).cast("bigint").alias("sessions_with_cart"),
            F.sum(F.when(F.col("_purchases") > 0, 1).otherwise(0)).cast("bigint").alias("sessions_with_purchase"),
            F.sum(F.when((F.col("_views") > 0) & (F.col("_carts") > 0), 1).otherwise(0))
            .cast("bigint")
            .alias("sessions_view_and_cart"),
            F.sum(F.when((F.col("_carts") > 0) & (F.col("_purchases") > 0), 1).otherwise(0))
            .cast("bigint")
            .alias("sessions_cart_and_purchase"),
        )
        .withColumn(
            "view_to_cart_rate",
            safe_rate(F.col("sessions_view_and_cart"), F.col("sessions_with_view")),
        )
        .withColumn(
            "cart_to_purchase_rate",
            safe_rate(F.col("sessions_cart_and_purchase"), F.col("sessions_with_cart")),
        )
        .withColumn(
            "conversion_rate",
            safe_rate(F.col("sessions_with_purchase"), F.col("active_sessions")),
        )
        .withColumn(
            "cube_key_hash",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("event_date").cast("string"),
                    F.col("event_hour").cast("string"),
                    F.coalesce(F.col("category_code"), F.lit("__NULL__")),
                    F.coalesce(F.col("brand"), F.lit("__NULL__")),
                ),
                256,
            ),
        )
        .withColumn("processing_timestamp", F.current_timestamp())
        .select(
            "cube_key_hash",
            "event_date",
            "event_hour",
            "hour_timestamp",
            "category_code",
            "brand",
            "views_count",
            "cart_count",
            "purchase_count",
            "active_sessions",
            "sessions_with_view",
            "sessions_with_cart",
            "sessions_with_purchase",
            "sessions_view_and_cart",
            "sessions_cart_and_purchase",
            "view_to_cart_rate",
            "cart_to_purchase_rate",
            "conversion_rate",
            "processing_timestamp",
        )
    )

    assert_no_raw_identifiers(cube_df, "gold_funnel_cube")
    metrics = {
        "input_events": int(scoped.count()),
        "gold_funnel_cube_rows": int(cube_df.count()),
    }
    return cube_df, metrics
