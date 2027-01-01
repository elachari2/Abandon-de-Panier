"""Structured Streaming runner for REES46 events and Debezium CDC (Ticket B3).

Uses distinct persistent checkpoints per query, controlled micro-batch triggers,
graceful shutdown, explicit status classification (`VALID`/`INVALID`/`TOMBSTONE`),
and optional DLQ forwarding to the existing `ecommerce.dlq.events` topic.
Does NOT include Delta Lake (reserved for Ticket B4).
"""

from __future__ import annotations

import json
import logging
import signal
import sys
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from streaming.spark.checkpoints import get_distinct_checkpoints
from streaming.spark.config import SparkStreamingConfig
from streaming.spark.error_handler import build_dlq_dataframe, write_dlq_to_kafka
from streaming.spark.kafka_reader import read_kafka_stream
from streaming.spark.processors.events_processor import transform_rees46_stream
from streaming.spark.processors.products_cdc_processor import transform_products_cdc_stream
from streaming.spark.spark_session import build_spark_session
from streaming.spark.validators import STATUS_INVALID, STATUS_TOMBSTONE, STATUS_VALID


def configure_logger(level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger("streaming.spark")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger


class SparkStreamingRunner:
    """Manages Structured Streaming queries for `ecommerce.raw.events` and `cdc.public.products`."""

    def __init__(
        self,
        config: SparkStreamingConfig,
        spark: SparkSession | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.spark = spark
        self.logger = logger or configure_logger("INFO")
        self.queries: list[StreamingQuery] = []
        self.stats: dict[str, dict[str, int]] = {
            "raw_events": {"batches": 0, "total": 0, "valid": 0, "invalid": 0},
            "products_cdc": {
                "batches": 0,
                "total": 0,
                "valid": 0,
                "tombstone": 0,
                "invalid": 0,
                "op_c": 0,
                "op_u": 0,
                "op_d": 0,
            },
        }
        self._stop_requested = False

    def request_stop(self, *_args: Any) -> None:
        self.logger.warning("Stop signal received; stopping active streaming queries cleanly...")
        self._stop_requested = True
        for query in self.queries:
            if query.isActive:
                query.stop()

    def _handle_raw_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        classified = transform_rees46_stream(batch_df).cache()
        try:
            counts = {
                row["validation_status"]: int(row["count"])
                for row in classified.groupBy("validation_status").count().collect()
            }
            valid_count = counts.get(STATUS_VALID, 0)
            invalid_count = counts.get(STATUS_INVALID, 0)
            total = valid_count + invalid_count

            s = self.stats["raw_events"]
            s["batches"] += 1
            s["total"] += total
            s["valid"] += valid_count
            s["invalid"] += invalid_count

            self.logger.info(
                "raw_events batch=%d total=%d valid=%d invalid=%d",
                batch_id,
                total,
                valid_count,
                invalid_count,
            )

            if invalid_count > 0 and self.config.publish_dlq_to_kafka:
                invalid_df = classified.filter(F.col("validation_status") == F.lit(STATUS_INVALID))
                dlq_df = build_dlq_dataframe(invalid_df, error_type="rees46_validation_error")
                write_dlq_to_kafka(dlq_df, self.config.bootstrap_servers, self.config.dlq_topic)
        finally:
            classified.unpersist()

    def _handle_cdc_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        classified = transform_products_cdc_stream(batch_df).cache()
        try:
            counts = {
                row["validation_status"]: int(row["count"])
                for row in classified.groupBy("validation_status").count().collect()
            }
            op_counts = {
                row["cdc_op"]: int(row["count"])
                for row in classified.filter(F.col("validation_status") == F.lit(STATUS_VALID))
                .groupBy("cdc_op")
                .count()
                .collect()
                if row["cdc_op"] is not None
            }
            valid_count = counts.get(STATUS_VALID, 0)
            tomb_count = counts.get(STATUS_TOMBSTONE, 0)
            invalid_count = counts.get(STATUS_INVALID, 0)
            total = valid_count + tomb_count + invalid_count

            s = self.stats["products_cdc"]
            s["batches"] += 1
            s["total"] += total
            s["valid"] += valid_count
            s["tombstone"] += tomb_count
            s["invalid"] += invalid_count
            s["op_c"] += op_counts.get("c", 0)
            s["op_u"] += op_counts.get("u", 0)
            s["op_d"] += op_counts.get("d", 0)

            self.logger.info(
                "products_cdc batch=%d total=%d valid=%d (c=%d u=%d d=%d) tombstone=%d invalid=%d",
                batch_id,
                total,
                valid_count,
                op_counts.get("c", 0),
                op_counts.get("u", 0),
                op_counts.get("d", 0),
                tomb_count,
                invalid_count,
            )

            if invalid_count > 0 and self.config.publish_dlq_to_kafka:
                invalid_df = classified.filter(F.col("validation_status") == F.lit(STATUS_INVALID))
                dlq_df = build_dlq_dataframe(invalid_df, error_type="cdc_validation_error")
                write_dlq_to_kafka(dlq_df, self.config.bootstrap_servers, self.config.dlq_topic)
        finally:
            classified.unpersist()

    def run(
        self,
        stream: str = "both",
        available_now: bool = True,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]:
        """Start selected Structured Streaming queries and return execution summary."""
        if stream not in {"events", "cdc", "both"}:
            raise ValueError(f"Unsupported stream '{stream}'. Expected events, cdc, or both.")

        owns_spark = self.spark is None
        spark = self.spark or build_spark_session(self.config, with_kafka=True)
        self.spark = spark
        checkpoints = get_distinct_checkpoints(self.config)
        trigger_kwargs = (
            {"availableNow": True}
            if available_now
            else {"processingTime": self.config.trigger_interval}
        )

        self.logger.info("Starting B3 streaming config=%s", json.dumps(self.config.to_safe_dict()))
        self.queries = []

        try:
            if stream in {"events", "both"}:
                raw_sdf = read_kafka_stream(spark, self.config, self.config.raw_topic)
                q_raw = (
                    raw_sdf.writeStream.queryName("b3_raw_events")
                    .foreachBatch(self._handle_raw_batch)
                    .option("checkpointLocation", str(checkpoints["raw_events"]))
                    .trigger(**trigger_kwargs)
                    .start()
                )
                self.queries.append(q_raw)

            if stream in {"cdc", "both"}:
                cdc_sdf = read_kafka_stream(spark, self.config, self.config.cdc_topic)
                q_cdc = (
                    cdc_sdf.writeStream.queryName("b3_products_cdc")
                    .foreachBatch(self._handle_cdc_batch)
                    .option("checkpointLocation", str(checkpoints["products_cdc"]))
                    .trigger(**trigger_kwargs)
                    .start()
                )
                self.queries.append(q_cdc)

            for query in self.queries:
                if available_now:
                    query.awaitTermination()
                elif timeout_sec is not None:
                    query.awaitTermination(timeout=timeout_sec)
                    if query.isActive:
                        query.stop()
                else:
                    query.awaitTermination()
        finally:
            for query in self.queries:
                if query.isActive:
                    query.stop()
            if owns_spark:
                spark.stop()

        summary = {
            "stream": stream,
            "available_now": available_now,
            "checkpoints": {k: str(v) for k, v in checkpoints.items()},
            "stats": self.stats,
            "stopped_early": self._stop_requested,
        }
        self.logger.info("Finished B3 streaming summary=%s", json.dumps(summary))
        return summary


def install_signal_handlers(runner: SparkStreamingRunner) -> None:
    signal.signal(signal.SIGINT, runner.request_stop)
    signal.signal(signal.SIGTERM, runner.request_stop)
