"""End-to-end Silver Lakehouse runner (Bronze -> Silver + Great Expectations) (B5)."""

from __future__ import annotations

import json
import logging
import sys
from typing import Any

from pyspark.sql import SparkSession

from streaming.lakehouse.delta_tables import build_delta_spark_session, is_delta_table
from streaming.lakehouse.silver.config import SilverConfig
from streaming.lakehouse.silver.events_cleaner import clean_bronze_events
from streaming.lakehouse.silver.hmac_pseudonymizer import load_hmac_secret
from streaming.lakehouse.silver.products_processor import (
    build_silver_products_updates,
    merge_silver_products,
)
from streaming.lakehouse.silver.quality.quality_runner import (
    validate_silver_events,
    validate_silver_products,
    validate_silver_sessions,
)
from streaming.lakehouse.silver.sessionizer import build_silver_sessions
from streaming.lakehouse.silver.silver_writer import (
    write_quarantine_idempotent,
    write_silver_events_idempotent,
    write_silver_sessions_idempotent,
)


def configure_logger(level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger("streaming.lakehouse.silver")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger


class SilverLakehouseRunner:
    """Builds `silver_events`, `silver_products`, `silver_sessions` and runs GE checks."""

    def __init__(
        self,
        config: SilverConfig,
        spark: SparkSession | None = None,
        hmac_secret: bytes | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.spark = spark
        self._hmac_secret = hmac_secret
        self.logger = logger or configure_logger("INFO")

    def run_batch(self, run_quality: bool = True) -> dict[str, Any]:
        """Execute idempotent Bronze -> Silver build without altering Bronze tables."""
        secret = self._hmac_secret if self._hmac_secret is not None else load_hmac_secret(self.config.hmac_env_var)

        owns_spark = self.spark is None
        spark = self.spark or build_delta_spark_session(self.config.to_delta_config(), with_kafka=False)
        self.spark = spark

        self.logger.info("Starting Silver build config=%s", json.dumps(self.config.to_safe_dict()))
        try:
            # 1. silver_events
            bronze_events = spark.read.format("delta").load(str(self.config.bronze_events_path))
            silver_events, quarantine_events, ev_metrics = clean_bronze_events(
                bronze_events, self.config, secret
            )
            write_silver_events_idempotent(spark, silver_events, str(self.config.silver_events_path))
            write_quarantine_idempotent(spark, quarantine_events, str(self.config.quarantine_events_path))

            # 2. silver_products (CDC)
            bronze_cdc = spark.read.format("delta").load(str(self.config.bronze_products_cdc_path))
            prod_updates, quarantine_cdc, cdc_metrics = build_silver_products_updates(bronze_cdc)
            prod_state_metrics = merge_silver_products(
                spark, prod_updates, str(self.config.silver_products_path)
            )
            write_quarantine_idempotent(spark, quarantine_cdc, str(self.config.quarantine_products_path))

            # 3. silver_sessions (from persisted silver_events)
            persisted_events = spark.read.format("delta").load(str(self.config.silver_events_path))
            silver_sessions, sess_metrics = build_silver_sessions(
                persisted_events,
                inactivity_timeout_seconds=self.config.inactivity_timeout_seconds,
                hmac_secret=secret,
            )
            write_silver_sessions_idempotent(
                spark, silver_sessions, str(self.config.silver_sessions_path)
            )

            quality_reports: dict[str, Any] = {}
            if run_quality:
                persisted_products = spark.read.format("delta").load(str(self.config.silver_products_path))
                persisted_sessions = spark.read.format("delta").load(str(self.config.silver_sessions_path))
                quality_reports["silver_events"] = validate_silver_events(persisted_events, self.config)
                quality_reports["silver_products"] = validate_silver_products(persisted_products, self.config)
                quality_reports["silver_sessions"] = validate_silver_sessions(persisted_sessions, self.config)

            summary = {
                "events": ev_metrics,
                "products": {**cdc_metrics, **prod_state_metrics},
                "sessions": sess_metrics,
                "quality": {
                    k: {
                        "success": v["success"],
                        "rows_checked": v["rows_checked"],
                        "conformance_rate_pct": v["conformance_rate_pct"],
                        "rules_passed": v["rules_passed"],
                        "rules_total": v["rules_total"],
                        "rules_failed": v["rules_failed"],
                        "json_report_path": v["json_report_path"],
                        "html_report_path": v["html_report_path"],
                    }
                    for k, v in quality_reports.items()
                },
            }
            self.logger.info("Finished Silver build summary=%s", json.dumps(summary))
            return summary
        finally:
            if owns_spark:
                spark.stop()

    def status(self) -> dict[str, Any]:
        """Inspect all 3 Silver Delta tables and latest quality reports."""
        owns_spark = self.spark is None
        spark = self.spark or build_delta_spark_session(self.config.to_delta_config(), with_kafka=False)
        self.spark = spark
        try:
            tables: dict[str, Any] = {}
            for name, path in (
                ("silver_events", self.config.silver_events_path),
                ("silver_products", self.config.silver_products_path),
                ("silver_sessions", self.config.silver_sessions_path),
                ("quarantine_events", self.config.quarantine_events_path),
                ("quarantine_products", self.config.quarantine_products_path),
            ):
                if is_delta_table(path):
                    df = spark.read.format("delta").load(str(path))
                    tables[name] = {
                        "exists": True,
                        "path": str(path),
                        "row_count": int(df.count()),
                        "columns": df.columns,
                    }
                else:
                    tables[name] = {"exists": False, "path": str(path)}
            return tables
        finally:
            if owns_spark:
                spark.stop()
