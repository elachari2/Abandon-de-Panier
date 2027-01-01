"""Builder for `gold_kpi_hourly` Delta table (Ticket B6).

Grain: 1 row per UTC event hour (`hour_timestamp`).
- Temporal convention: uniform UTC event-hour (`date_trunc('hour', event_time)`).
- Session KPIs (`active_sessions`, `sessions_with_view`, `sessions_with_cart`,
  `converted_sessions`, `sessions_view_and_cart`, `sessions_cart_and_purchase`) are
  computed on distinct pseudonymized `session_id_hash` from `silver_sessions`.
- Rates use `safe_rate` (SQL NULL when denominator == 0; strictly in `[0, 1]` when calculable).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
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

GOLD_KPI_HOURLY_SCHEMA = StructType(
    [
        StructField("hour_timestamp", TimestampType(), False),
        StructField("event_date", DateType(), False),
        StructField("views_count", LongType(), False),
        StructField("cart_count", LongType(), False),
        StructField("purchase_count", LongType(), False),
        StructField("active_sessions", LongType(), False),
        StructField("sessions_with_view", LongType(), False),
        StructField("sessions_with_cart", LongType(), False),
        StructField("converted_sessions", LongType(), False),
        StructField("sessions_view_and_cart", LongType(), False),
        StructField("sessions_cart_and_purchase", LongType(), False),
        StructField("view_to_cart_rate", DoubleType(), True),
        StructField("cart_to_purchase_rate", DoubleType(), True),
        StructField("conversion_rate", DoubleType(), True),
        StructField("average_view_price", DoubleType(), True),
        StructField("total_purchase_value", DoubleType(), False),
        StructField("unique_products_viewed", LongType(), False),
        StructField("processing_timestamp", TimestampType(), False),
    ]
)


def build_gold_kpi_hourly(
    silver_events_df: DataFrame,
    silver_sessions_df: DataFrame,
    period_start: str | None = None,
    period_end: str | None = None,
) -> tuple[DataFrame, dict[str, int]]:
    """Build `gold_kpi_hourly` at UTC `hour_timestamp` grain."""
    mapped = map_events_to_sessions(silver_events_df, silver_sessions_df)
    scoped = filter_time_window(mapped, "event_time", period_start, period_end)

    enriched = scoped.withColumn("hour_timestamp", F.date_trunc("hour", F.col("event_time")))

    # Event-level hourly aggregates
    event_agg = enriched.groupBy("hour_timestamp").agg(
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).cast("bigint").alias("views_count"),
        F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).cast("bigint").alias("cart_count"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).cast("bigint").alias("purchase_count"),
        F.round(F.avg(F.when(F.col("event_type") == "view", F.col("price"))), 2).alias("average_view_price"),
        F.round(
            F.coalesce(
                F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)),
                F.lit(0.0),
            ),
            2,
        ).alias("total_purchase_value"),
        F.countDistinct(
            F.when(F.col("event_type") == "view", F.col("product_id"))
        )
        .cast("bigint")
        .alias("unique_products_viewed"),
    )

    # Session-level hourly aggregates (strictly distinct session_id_hash, never raw event counts)
    per_session_hour = enriched.groupBy("hour_timestamp", "session_id_hash").agg(
        F.max(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("_has_view"),
        F.max(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("_has_cart"),
        F.max(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("_has_purchase"),
    )

    session_agg = per_session_hour.groupBy("hour_timestamp").agg(
        F.count("*").cast("bigint").alias("active_sessions"),
        F.sum("_has_view").cast("bigint").alias("sessions_with_view"),
        F.sum("_has_cart").cast("bigint").alias("sessions_with_cart"),
        F.sum("_has_purchase").cast("bigint").alias("converted_sessions"),
        F.sum(F.when((F.col("_has_view") == 1) & (F.col("_has_cart") == 1), 1).otherwise(0))
        .cast("bigint")
        .alias("sessions_view_and_cart"),
        F.sum(F.when((F.col("_has_cart") == 1) & (F.col("_has_purchase") == 1), 1).otherwise(0))
        .cast("bigint")
        .alias("sessions_cart_and_purchase"),
    )

    kpi_df = (
        event_agg.join(session_agg, on="hour_timestamp", how="inner")
        .withColumn("event_date", F.to_date("hour_timestamp"))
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
            safe_rate(F.col("converted_sessions"), F.col("active_sessions")),
        )
        .withColumn("processing_timestamp", F.current_timestamp())
        .select(
            "hour_timestamp",
            "event_date",
            "views_count",
            "cart_count",
            "purchase_count",
            "active_sessions",
            "sessions_with_view",
            "sessions_with_cart",
            "converted_sessions",
            "sessions_view_and_cart",
            "sessions_cart_and_purchase",
            "view_to_cart_rate",
            "cart_to_purchase_rate",
            "conversion_rate",
            "average_view_price",
            "total_purchase_value",
            "unique_products_viewed",
            "processing_timestamp",
        )
    )

    assert_no_raw_identifiers(kpi_df, "gold_kpi_hourly")
    metrics = {
        "input_events": int(scoped.count()),
        "gold_kpi_hourly_rows": int(kpi_df.count()),
    }
    return kpi_df, metrics
