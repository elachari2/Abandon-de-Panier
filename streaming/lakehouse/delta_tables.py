"""Delta Lake 3.3.1 SparkSession builder and Bronze table definitions (Ticket B4).

Reuses B3 schemas (`REES46_EVENT_SCHEMA`, `DEBEZIUM_PRODUCT_ROW_SCHEMA`,
`DEBEZIUM_SOURCE_SCHEMA`) without duplication. Uses a persistent local Delta log
on the Docker volume `lakehouse_delta_data:/opt/lakehouse`.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.spark.schemas.debezium_schema import (
    DEBEZIUM_PRODUCT_ROW_SCHEMA,
    DEBEZIUM_SOURCE_SCHEMA,
)

# Exact Bronze schema for `bronze_events` (9 real REES46 columns + raw + Kafka metadata).
BRONZE_EVENTS_SCHEMA = StructType(
    [
        StructField("event_time", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", LongType(), True),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("user_id", LongType(), True),
        StructField("user_session", StringType(), True),
        StructField("raw_value", StringType(), True),
        StructField("kafka_key", StringType(), True),
        StructField("record_status", StringType(), False),
        StructField("error_reason", StringType(), True),
        StructField("ingestion_timestamp", TimestampType(), False),
        StructField("ingestion_date", DateType(), False),
        StructField("source_topic", StringType(), False),
        StructField("source_partition", IntegerType(), False),
        StructField("source_offset", LongType(), False),
        StructField("kafka_timestamp", TimestampType(), True),
    ]
)

# Exact Bronze schema for `bronze_products_cdc` (lossless Debezium envelope + Kafka metadata).
BRONZE_PRODUCTS_CDC_SCHEMA = StructType(
    [
        StructField("kafka_key", StringType(), True),
        StructField("raw_value", StringType(), True),
        StructField("schema_json", StringType(), True),
        StructField("payload_json", StringType(), True),
        StructField("op", StringType(), True),
        StructField("product_id", LongType(), True),
        StructField("before", DEBEZIUM_PRODUCT_ROW_SCHEMA, True),
        StructField("after", DEBEZIUM_PRODUCT_ROW_SCHEMA, True),
        StructField("source", DEBEZIUM_SOURCE_SCHEMA, True),
        StructField("ts_ms", LongType(), True),
        StructField("transaction_json", StringType(), True),
        StructField("is_tombstone", BooleanType(), False),
        StructField("record_status", StringType(), False),
        StructField("error_reason", StringType(), True),
        StructField("ingestion_timestamp", TimestampType(), False),
        StructField("ingestion_date", DateType(), False),
        StructField("source_topic", StringType(), False),
        StructField("source_partition", IntegerType(), False),
        StructField("source_offset", LongType(), False),
        StructField("kafka_timestamp", TimestampType(), True),
    ]
)


def _collect_jar_classpath(config: DeltaLakeConfig, with_kafka: bool = True) -> str | None:
    dirs: list[Path] = []
    if with_kafka and config.kafka_jars_dir is not None and config.kafka_jars_dir.is_dir():
        dirs.append(config.kafka_jars_dir)
    if config.delta_jars_dir is not None and config.delta_jars_dir.is_dir():
        dirs.append(config.delta_jars_dir)

    jars: list[str] = []
    for directory in dirs:
        jars.extend(sorted(str(p) for p in directory.glob("*.jar")))
    if not jars:
        return None
    sep = ";" if os.name == "nt" else ":"
    return sep.join(jars)


def build_delta_spark_session(
    config: DeltaLakeConfig,
    with_kafka: bool = True,
) -> SparkSession:
    """Create a SparkSession configured for Delta Lake 3.3.1 (and optionally Kafka)."""
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    config.warehouse_dir.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.master(config.spark_master)
        .appName(config.app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.warehouse.dir", str(config.warehouse_dir))
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )

    classpath = _collect_jar_classpath(config, with_kafka=with_kafka)
    if classpath:
        builder = builder.config("spark.driver.extraClassPath", classpath)
        if os.name != "nt":
            builder = builder.config("spark.executor.extraClassPath", classpath)
    else:
        packages = [config.delta_package]
        if with_kafka:
            packages.append(config.kafka_package)
        builder = builder.config("spark.jars.packages", ",".join(packages))

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(config.log_level)
    return spark


def is_delta_table(path: Path) -> bool:
    """Return True if a Delta transaction log (`_delta_log`) exists at `path`."""
    return (path / "_delta_log").is_dir()


def _init_single_table(
    spark: SparkSession,
    table_name: str,
    table_path: Path,
    schema: StructType,
) -> dict[str, Any]:
    """Create a Delta table idempotently WITHOUT ever overwriting existing data."""
    table_path.mkdir(parents=True, exist_ok=True)
    already_exists = is_delta_table(table_path)
    if not already_exists:
        empty_df = spark.createDataFrame([], schema=schema)
        (
            empty_df.write.format("delta")
            .mode("ignore")
            .partitionBy("ingestion_date")
            .save(str(table_path))
        )
    # Register path-backed Delta table in current Spark catalog session
    spark.sql(f"CREATE TABLE IF NOT EXISTS `{table_name}` USING DELTA LOCATION '{table_path}'")
    return {
        "table": table_name,
        "path": str(table_path),
        "created_now": not already_exists,
        "delta_log_present": is_delta_table(table_path),
    }


def init_bronze_tables(spark: SparkSession, config: DeltaLakeConfig) -> list[dict[str, Any]]:
    """Idempotently initialize both Bronze Delta tables (never overwrites existing data)."""
    events_info = _init_single_table(
        spark,
        config.bronze_events_table,
        config.bronze_events_path,
        BRONZE_EVENTS_SCHEMA,
    )
    cdc_info = _init_single_table(
        spark,
        config.bronze_products_cdc_table,
        config.bronze_products_cdc_path,
        BRONZE_PRODUCTS_CDC_SCHEMA,
    )
    return [events_info, cdc_info]


def inspect_bronze_tables(
    spark: SparkSession,
    config: DeltaLakeConfig,
    sample_limit: int = 5,
) -> dict[str, Any]:
    """Return row counts, schema, partition status, and small sample for both Bronze tables."""
    report: dict[str, Any] = {}
    for table_name, path in (
        (config.bronze_events_table, config.bronze_events_path),
        (config.bronze_products_cdc_table, config.bronze_products_cdc_path),
    ):
        if not is_delta_table(path):
            report[table_name] = {"exists": False, "path": str(path)}
            continue
        df = spark.read.format("delta").load(str(path))
        count = int(df.count())
        status_counts = {
            r["record_status"]: int(r["count"])
            for r in df.groupBy("record_status").count().collect()
        }
        sample_cols = (
            ["event_type", "product_id", "price", "user_session", "record_status", "source_partition", "source_offset", "ingestion_date"]
            if table_name == config.bronze_events_table
            else ["op", "product_id", "is_tombstone", "record_status", "source_partition", "source_offset", "ingestion_date"]
        )
        sample_rows = [
            {k: str(v) if v is not None else None for k, v in row.asDict().items()}
            for row in df.select(*sample_cols).orderBy("source_partition", "source_offset").limit(sample_limit).collect()
        ]
        report[table_name] = {
            "exists": True,
            "path": str(path),
            "row_count": count,
            "status_counts": status_counts,
            "columns": df.columns,
            "sample": sample_rows,
        }
    return report
