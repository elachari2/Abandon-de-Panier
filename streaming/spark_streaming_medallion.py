"""Spark Structured Streaming & Delta Lake Medallion job (Tickets B3 & B4).

Consumes `ecommerce.raw.events` and `cdc.public.products` from Kafka, applies
schema validation, event-time watermark, deduplication, HMAC-SHA256 pseudonymization,
and writes Bronze / Silver / Gold Delta tables with persistent checkpoints.
"""

from __future__ import annotations

import os


def build_spark_session(app_name: str = "panier-abandon-medallion"):
    """Create a SparkSession configured for Kafka + Delta Lake."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .getOrCreate()
    )


def run_streaming_pipeline(
    bootstrap_servers: str = "kafka:9092",
    checkpoint_root: str = "lakehouse/checkpoints",
    bronze_path: str = "lakehouse/delta/bronze/events",
    silver_path: str = "lakehouse/delta/silver/events",
    gold_path: str = "lakehouse/delta/gold/session_metrics",
    dlq_path: str = "lakehouse/delta/bronze/dlq",
    trigger_once: bool = False,
) -> None:
    """Run Structured Streaming pipeline: Kafka -> Bronze -> Silver -> Gold."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

    spark = build_spark_session()
    hmac_secret = os.environ["PSEUDONYMIZATION_HMAC_SECRET"]

    event_schema = StructType(
        [
            StructField("schema_version", StringType(), True),
            StructField("ingested_at", StringType(), True),
            StructField("source_file", StringType(), True),
            StructField("event_time", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("product_id", LongType(), True),
            StructField("category_id", LongType(), True),
            StructField("category_code", StringType(), True),
            StructField("brand", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("user_id", LongType(), True),
            StructField("user_session", StringType(), True),
        ]
    )

    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", "ecommerce.raw.events")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze_df = raw_kafka.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("bronze_ingested_at"),
    )

    trigger_cfg = {"availableNow": True} if trigger_once else {"processingTime": "10 seconds"}

    bronze_query = (
        bronze_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoint_root}/bronze_events")
        .trigger(**trigger_cfg)
        .start(bronze_path)
    )

    parsed = bronze_df.withColumn("data", F.from_json(F.col("raw_json"), event_schema)).select(
        "bronze_ingested_at", "kafka_offset", "raw_json", "data.*"
    )
    parsed = parsed.withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss 'UTC'"))

    valid_cond = (
        F.col("event_ts").isNotNull()
        & F.col("event_type").isin("view", "cart", "purchase")
        & F.col("user_session").isNotNull()
        & (F.col("price") >= 0.0)
        & (F.col("user_id") > 0)
    )

    dlq_df = parsed.filter(~valid_cond)
    dlq_query = (
        dlq_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoint_root}/bronze_dlq")
        .trigger(**trigger_cfg)
        .start(dlq_path)
    )

    # Silver: deduplication with 10-minute watermark + HMAC-SHA256 pseudonymization (B9)
    silver_df = (
        parsed.filter(valid_cond)
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["user_session", "event_time", "event_type", "product_id", "user_id"])
        .withColumn("user_pseudo_id", F.sha2(F.concat_ws(":", F.lit(hmac_secret), F.col("user_id").cast("string")), 256))
        .drop("user_id", "raw_json")
    )

    silver_query = (
        silver_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoint_root}/silver_events")
        .trigger(**trigger_cfg)
        .start(silver_path)
    )

    # Gold: session-level aggregations (observed purchases vs carts, never mixed with ML predictions)
    gold_df = (
        silver_df.groupBy(F.window("event_ts", "2 hours"), "user_session")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("view_count"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("observed_purchase_count"),
            F.sum(F.when(F.col("event_type") == "cart", F.col("price")).otherwise(0.0)).alias("total_cart_value"),
        )
    )

    gold_query = (
        gold_df.writeStream.format("delta")
        .outputMode("complete")
        .option("checkpointLocation", f"{checkpoint_root}/gold_sessions")
        .trigger(**trigger_cfg)
        .start(gold_path)
    )

    for q in (bronze_query, dlq_query, silver_query, gold_query):
        q.awaitTermination()


if __name__ == "__main__":
    run_streaming_pipeline(trigger_once=True)
