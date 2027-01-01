"""Runner orchestrating the two independent Bronze Delta streaming queries (Ticket B4)."""

from __future__ import annotations

import json
import logging
import signal
import sys
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from streaming.lakehouse.bronze_writer import (
    prepare_bronze_events_df,
    prepare_bronze_products_cdc_df,
    start_bronze_delta_stream,
)
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import (
    build_delta_spark_session,
    init_bronze_tables,
    inspect_bronze_tables,
)
from streaming.spark.kafka_reader import read_kafka_stream


def configure_logger(level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger("streaming.lakehouse")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger


class BronzeLakehouseRunner:
    """Runs `kafka_raw -> bronze_events` and `kafka_cdc -> bronze_products_cdc` independently."""

    def __init__(
        self,
        config: DeltaLakeConfig,
        spark: SparkSession | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.spark = spark
        self.logger = logger or configure_logger("INFO")
        self.queries: list[StreamingQuery] = []
        self._stop_requested = False

    def request_stop(self, *_args: Any) -> None:
        self.logger.warning("Stop signal received; stopping Bronze Delta streams cleanly...")
        self._stop_requested = True
        for q in self.queries:
            if q.isActive:
                q.stop()

    def run(
        self,
        stream: str = "both",
        available_now: bool = True,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]:
        if stream not in {"events", "cdc", "both"}:
            raise ValueError(f"Unsupported stream '{stream}'. Expected events, cdc, or both.")

        owns_spark = self.spark is None
        spark = self.spark or build_delta_spark_session(self.config, with_kafka=True)
        self.spark = spark
        kafka_cfg = self.config.to_spark_streaming_config()

        init_info = init_bronze_tables(spark, self.config)
        self.logger.info("Starting B4 Bronze Delta streams config=%s", json.dumps(self.config.to_safe_dict()))
        self.queries = []

        try:
            if stream in {"events", "both"}:
                self.config.checkpoint_events_dir.mkdir(parents=True, exist_ok=True)
                raw_sdf = read_kafka_stream(spark, kafka_cfg, self.config.raw_topic)
                bronze_events_sdf = prepare_bronze_events_df(raw_sdf)
                q_events = start_bronze_delta_stream(
                    bronze_events_sdf,
                    query_name="b4_bronze_events",
                    target_path=str(self.config.bronze_events_path),
                    checkpoint_dir=str(self.config.checkpoint_events_dir),
                    config=self.config,
                    available_now=available_now,
                )
                self.queries.append(q_events)

            if stream in {"cdc", "both"}:
                self.config.checkpoint_cdc_dir.mkdir(parents=True, exist_ok=True)
                cdc_sdf = read_kafka_stream(spark, kafka_cfg, self.config.cdc_topic)
                bronze_cdc_sdf = prepare_bronze_products_cdc_df(cdc_sdf)
                q_cdc = start_bronze_delta_stream(
                    bronze_cdc_sdf,
                    query_name="b4_bronze_products_cdc",
                    target_path=str(self.config.bronze_products_cdc_path),
                    checkpoint_dir=str(self.config.checkpoint_cdc_dir),
                    config=self.config,
                    available_now=available_now,
                )
                self.queries.append(q_cdc)

            progress_summary: dict[str, dict[str, Any]] = {}
            for q in self.queries:
                if available_now:
                    q.awaitTermination()
                elif timeout_sec is not None:
                    q.awaitTermination(timeout=timeout_sec)
                    if q.isActive:
                        q.stop()
                else:
                    q.awaitTermination()
                lp = q.lastProgress
                progress_summary[q.name] = {
                    "numInputRows": lp.get("numInputRows", 0) if lp else 0,
                    "batchId": lp.get("batchId") if lp else None,
                    "sources": lp.get("sources", []) if lp else [],
                }

            tables_info = inspect_bronze_tables(spark, self.config, sample_limit=3)
        finally:
            for q in self.queries:
                if q.isActive:
                    q.stop()
            if owns_spark:
                spark.stop()

        summary = {
            "stream": stream,
            "available_now": available_now,
            "init": init_info,
            "query_progress": progress_summary,
            "tables": tables_info,
            "stopped_early": self._stop_requested,
        }
        self.logger.info("Finished B4 Bronze run summary=%s", json.dumps(summary))
        return summary


def install_signal_handlers(runner: BronzeLakehouseRunner) -> None:
    signal.signal(signal.SIGINT, runner.request_stop)
    signal.signal(signal.SIGTERM, runner.request_stop)
