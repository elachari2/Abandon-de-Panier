"""End-to-end Gold Lakehouse runner (Silver -> Gold + Great Expectations) (B6)."""

from __future__ import annotations

import json
import logging
import sys
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streaming.lakehouse.delta_tables import build_delta_spark_session, is_delta_table
from streaming.lakehouse.gold.config import GoldConfig
from streaming.lakehouse.gold.funnel_cube import build_gold_funnel_cube
from streaming.lakehouse.gold.gold_validators import (
    validate_gold_funnel_cube,
    validate_gold_kpi_hourly,
    validate_gold_session_features,
)
from streaming.lakehouse.gold.gold_writer import (
    write_gold_funnel_cube,
    write_gold_kpi_hourly,
    write_gold_session_features,
)
from streaming.lakehouse.gold.hourly_kpis import build_gold_kpi_hourly
from streaming.lakehouse.gold.session_features import build_gold_session_features


def configure_logger(level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger("streaming.lakehouse.gold")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger


class GoldLakehouseRunner:
    """Builds `gold_funnel_cube`, `gold_session_features`, `gold_kpi_hourly` from Silver."""

    def __init__(
        self,
        config: GoldConfig,
        spark: SparkSession | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.spark = spark
        self.logger = logger or configure_logger("INFO")

    def run(
        self,
        period_start: str | None = None,
        period_end: str | None = None,
        observation_t_max_utc: str | None = None,
        run_quality: bool = True,
    ) -> dict[str, Any]:
        """Run idempotent Silver -> Gold build (full or targeted UTC period)."""
        owns_spark = self.spark is None
        spark = self.spark or build_delta_spark_session(self.config.to_delta_config(), with_kafka=False)
        self.spark = spark

        mode_label = (
            f"period[{period_start}..{period_end})"
            if (period_start or period_end)
            else "full_idempotent"
        )
        self.logger.info(
            "Starting Gold build mode=%s config=%s",
            mode_label,
            json.dumps(self.config.to_safe_dict()),
        )

        try:
            silver_events = spark.read.format("delta").load(str(self.config.silver_events_path))
            silver_sessions = spark.read.format("delta").load(str(self.config.silver_sessions_path))

            # 1. gold_funnel_cube
            funnel_df, funnel_metrics = build_gold_funnel_cube(
                silver_events,
                silver_sessions,
                period_start=period_start,
                period_end=period_end,
            )
            funnel_persisted = write_gold_funnel_cube(
                spark,
                funnel_df,
                str(self.config.gold_funnel_cube_path),
                period_start=period_start,
                period_end=period_end,
            )
            funnel_metrics["persisted_total_rows"] = funnel_persisted

            # 2. gold_session_features (strictly causal t <= t0, H = 7200s)
            features_df, features_metrics = build_gold_session_features(
                silver_events,
                silver_sessions,
                self.config,
                period_start=period_start,
                period_end=period_end,
                observation_t_max_utc=observation_t_max_utc,
            )
            features_persisted = write_gold_session_features(
                spark,
                features_df,
                str(self.config.gold_session_features_path),
                period_start=period_start,
                period_end=period_end,
            )
            features_metrics["persisted_total_rows"] = features_persisted

            # 3. gold_kpi_hourly
            kpi_df, kpi_metrics = build_gold_kpi_hourly(
                silver_events,
                silver_sessions,
                period_start=period_start,
                period_end=period_end,
            )
            kpi_persisted = write_gold_kpi_hourly(
                spark,
                kpi_df,
                str(self.config.gold_kpi_hourly_path),
                period_start=period_start,
                period_end=period_end,
            )
            kpi_metrics["persisted_total_rows"] = kpi_persisted

            quality_reports: dict[str, Any] = {}
            if run_quality:
                p_funnel = spark.read.format("delta").load(str(self.config.gold_funnel_cube_path))
                p_features = spark.read.format("delta").load(str(self.config.gold_session_features_path))
                p_kpi = spark.read.format("delta").load(str(self.config.gold_kpi_hourly_path))

                # Full Silver reconciliation applies when no sub-period slice was requested
                ev_ref = silver_events if (period_start is None and period_end is None) else None
                quality_reports["gold_funnel_cube"] = validate_gold_funnel_cube(p_funnel, self.config, ev_ref)
                quality_reports["gold_session_features"] = validate_gold_session_features(p_features, self.config)
                quality_reports["gold_kpi_hourly"] = validate_gold_kpi_hourly(p_kpi, self.config, ev_ref)

            summary = {
                "mode": mode_label,
                "gold_funnel_cube": funnel_metrics,
                "gold_session_features": features_metrics,
                "gold_kpi_hourly": kpi_metrics,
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
            self.logger.info("Finished Gold build summary=%s", json.dumps(summary, default=str))
            return summary
        finally:
            if owns_spark:
                spark.stop()

    def status(self) -> dict[str, Any]:
        """Inspect all 3 Gold Delta tables (existence, row counts, columns, latest period)."""
        owns_spark = self.spark is None
        spark = self.spark or build_delta_spark_session(self.config.to_delta_config(), with_kafka=False)
        self.spark = spark
        try:
            tables: dict[str, Any] = {}
            for name, path, ts_col in (
                ("gold_funnel_cube", self.config.gold_funnel_cube_path, "hour_timestamp"),
                ("gold_session_features", self.config.gold_session_features_path, "t0_first_cart_time"),
                ("gold_kpi_hourly", self.config.gold_kpi_hourly_path, "hour_timestamp"),
            ):
                if is_delta_table(path):
                    df = spark.read.format("delta").load(str(path))
                    cnt = int(df.count())
                    bounds = df.agg(F.min(ts_col).alias("mn"), F.max(ts_col).alias("mx")).collect()[0]
                    tables[name] = {
                        "exists": True,
                        "path": str(path),
                        "row_count": cnt,
                        "min_period_utc": str(bounds["mn"]) if bounds["mn"] is not None else None,
                        "max_period_utc": str(bounds["mx"]) if bounds["mx"] is not None else None,
                        "columns": df.columns,
                    }
                else:
                    tables[name] = {"exists": False, "path": str(path)}
            return tables
        finally:
            if owns_spark:
                spark.stop()

    def latest_periods(self, limit: int = 10) -> dict[str, Any]:
        """Return the most recent available hourly periods from `gold_kpi_hourly`."""
        owns_spark = self.spark is None
        spark = self.spark or build_delta_spark_session(self.config.to_delta_config(), with_kafka=False)
        self.spark = spark
        try:
            if not is_delta_table(self.config.gold_kpi_hourly_path):
                return {"exists": False, "periods": []}
            df = spark.read.format("delta").load(str(self.config.gold_kpi_hourly_path))
            rows = (
                df.orderBy(F.col("hour_timestamp").desc())
                .limit(limit)
                .collect()
            )
            return {
                "exists": True,
                "periods": [
                    {k: str(v) if k in ("hour_timestamp", "event_date", "processing_timestamp") else v for k, v in r.asDict().items()}
                    for r in rows
                ],
            }
        finally:
            if owns_spark:
                spark.stop()
