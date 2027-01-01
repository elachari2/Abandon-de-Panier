"""Real integration tests for Delta Lake Gold layer (Ticket B6).

Covers Tests A, B, C, D, and E:
- Reads REAL B5 Silver Delta tables (`/opt/lakehouse/silver/*`) strictly read-only.
- Writes ONLY to isolated temporary Delta directories (never alters production
  Bronze, Silver, Gold, or B3/B4/B5 checkpoints).
- Cross-checks `gold_session_features` against the independent A2/A3 reference
  function `analytics.src.feature_engineering.compute_session_features_from_events`.
"""

from __future__ import annotations

import hashlib
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from analytics.src.feature_engineering import (
    BASE_MODEL_FEATURES,
    compute_session_features_from_events,
    prepare_training_dataset,
)
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session
from streaming.lakehouse.gold.config import GoldConfig
from streaming.lakehouse.gold.funnel_cube import build_gold_funnel_cube
from streaming.lakehouse.gold.gold_runner import GoldLakehouseRunner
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
from streaming.lakehouse.silver.sessionizer import build_silver_sessions
from tests.test_b6_gold_unit import SILVER_EVENTS_TEST_SCHEMA

REAL_SILVER_ROOT = Path("/opt/lakehouse")


def _h(val: str) -> str:
    return hashlib.sha256(val.encode("utf-8")).hexdigest()


def _ts(iso_str: str) -> datetime:
    return datetime.strptime(iso_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)


class TestB6GoldIntegration(unittest.TestCase):
    """Real Delta integration tests A–E reading live B5 Silver tables read-only."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="b6_it_"))
        cls.spark = build_delta_spark_session(
            DeltaLakeConfig(app_name="b6-gold-it", lakehouse_root=tmp, shuffle_partitions=2, log_level="ERROR"),
            with_kafka=False,
        )
        cls.real_silver_events = cls.spark.read.format("delta").load(
            str(REAL_SILVER_ROOT / "silver" / "events")
        )
        cls.real_silver_sessions = cls.spark.read.format("delta").load(
            str(REAL_SILVER_ROOT / "silver" / "sessions")
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    # Test A: gold_funnel_cube from real Silver reconciled with independent reference
    def test_a_funnel_cube_from_real_silver_matches_reference(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = GoldConfig(lakehouse_root=Path(td))
            cube_df, _ = build_gold_funnel_cube(self.real_silver_events, self.real_silver_sessions)
            written = write_gold_funnel_cube(self.spark, cube_df, str(cfg.gold_funnel_cube_path))
            self.assertGreater(written, 0)

            reloaded = self.spark.read.format("delta").load(str(cfg.gold_funnel_cube_path))
            self.assertEqual(reloaded.count(), written)

            # Independent reference directly from Silver events
            ref_ev = self.real_silver_events.groupBy("event_type").count().collect()
            ref_map = {r["event_type"]: int(r["count"]) for r in ref_ev}
            sums = reloaded.agg(
                F.sum("views_count").alias("v"),
                F.sum("cart_count").alias("c"),
                F.sum("purchase_count").alias("p"),
            ).collect()[0]
            self.assertEqual(int(sums["v"]), ref_map.get("view", 0))
            self.assertEqual(int(sums["c"]), ref_map.get("cart", 0))
            self.assertEqual(int(sums["p"]), ref_map.get("purchase", 0))

            rep = validate_gold_funnel_cube(reloaded, cfg, self.real_silver_events)
            self.assertTrue(rep["success"], rep["rules_failed"])

    # Test B: gold_session_features on real Silver + exact cross-check vs A2/A3 reference
    def test_b_session_features_matches_a2_a3_reference(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = GoldConfig(lakehouse_root=Path(td))

            # Part 1: Run on REAL B5 Silver (505 events, 2019-10-01 00:00:00..00:08:23)
            real_feat, m_real = build_gold_session_features(
                self.real_silver_events, self.real_silver_sessions, cfg
            )
            write_gold_session_features(self.spark, real_feat, str(cfg.gold_session_features_path))
            reloaded = self.spark.read.format("delta").load(str(cfg.gold_session_features_path))
            # 3 cart sessions in real Silver: 1 converts in 1s (target=1), 2 are right-censored (<7200s)
            self.assertEqual(m_real["initial_cart_sessions"], 3)
            self.assertEqual(m_real["censored_sessions_excluded"], 2)
            self.assertEqual(reloaded.count(), 1)
            row = reloaded.collect()[0]
            self.assertEqual(row["target_purchased"], 1)
            self.assertEqual(row["temporal_split"], "train")
            self.assertEqual(row["view_count"], 1)
            self.assertAlmostEqual(row["session_duration"], 1.0)
            self.assertAlmostEqual(row["total_cart_value"], 130.76)
            self.assertLessEqual(row["max_feature_event_time"], row["t0_first_cart_time"])

            rep = validate_gold_session_features(reloaded, cfg)
            self.assertTrue(rep["success"], rep["rules_failed"])

            # Part 2: Direct feature-by-feature parity check vs analytics A2/A3 reference engine
            raw_benchmark = [
                # s_pos: 2 pre-views, cart at t0, post-t0 view (ignored!), purchase at t0+300s (target=1)
                ("2019-10-10 10:00:00", "view", 101, "electronics", "samsung", 100.0, 1001, "s_pos"),
                ("2019-10-10 10:02:00", "view", 102, "electronics", "samsung", 200.0, 1001, "s_pos"),
                ("2019-10-10 10:05:00", "cart", 102, "electronics", "samsung", 200.0, 1001, "s_pos"),
                ("2019-10-10 10:07:00", "view", 103, "electronics", "apple", 900.0, 1001, "s_pos"),
                ("2019-10-10 10:10:00", "purchase", 102, "electronics", "samsung", 200.0, 1001, "s_pos"),
                # s_neg: direct cart (no pre-view), no purchase, observed > H (target=0)
                ("2019-10-22 14:00:00", "cart", 201, "appliances", "lg", 350.0, 1002, "s_neg"),
                # s_late: purchase at t0 + 7260s (> H) => target=0
                ("2019-10-27 08:00:00", "view", 301, "electronics", "xiaomi", 80.0, 1003, "s_late"),
                ("2019-10-27 08:01:00", "cart", 301, "electronics", "xiaomi", 80.0, 1003, "s_late"),
                ("2019-10-27 10:02:00", "purchase", 301, "electronics", "xiaomi", 80.0, 1003, "s_late"),
                # s_censored: negative in final hour before T_max => excluded
                ("2019-10-30 22:30:00", "cart", 401, "electronics", "sony", 400.0, 1004, "s_censored"),
                # Anchor T_max = 2019-10-30 23:00:00
                ("2019-10-30 23:00:00", "view", 999, "electronics", "sony", 50.0, 1009, "s_anchor"),
            ]
            pd_ref_in = pd.DataFrame(
                [
                    {
                        "event_time": f"{ts} UTC",
                        "event_type": et,
                        "product_id": pid,
                        "price": price,
                        "user_id": uid,
                        "user_session": sess,
                    }
                    for (ts, et, pid, _c, _b, price, uid, sess) in raw_benchmark
                ]
            )
            a2_ref = prepare_training_dataset(
                compute_session_features_from_events(pd_ref_in, horizon_seconds=7200, exclude_right_censored=True),
                exclude_multi_user=True,
                exclude_right_censor_margin=False,
            )

            now = datetime(2026, 12, 30, 1, 0, 0, tzinfo=timezone.utc)
            spark_ev = self.spark.createDataFrame(
                [
                    (
                        _ts(ts),
                        et,
                        int(pid),
                        100,
                        cat,
                        brand,
                        float(price),
                        _h(f"u:{uid}"),
                        _h(f"s:{sess}"),
                        "ecommerce.raw.events",
                        0,
                        i,
                        now,
                        now,
                        "VALID",
                    )
                    for i, (ts, et, pid, cat, brand, price, uid, sess) in enumerate(raw_benchmark)
                ],
                schema=SILVER_EVENTS_TEST_SCHEMA,
            )
            spark_ss, _ = build_silver_sessions(spark_ev, inactivity_timeout_seconds=10000)
            gold_bench, _ = build_gold_session_features(spark_ev, spark_ss, cfg)

            self.assertEqual(gold_bench.count(), len(a2_ref))
            gold_by_hash = {r["user_session_hash"]: r for r in gold_bench.collect()}
            for _, ref_row in a2_ref.iterrows():
                g_row = gold_by_hash[_h(f"s:{ref_row['user_session']}")]
                self.assertEqual(g_row["target_purchased"], int(ref_row["target_purchased"]))
                self.assertEqual(g_row["temporal_split"], str(ref_row["temporal_split"]))
                for feat_name in BASE_MODEL_FEATURES:
                    self.assertAlmostEqual(
                        float(g_row[feat_name]),
                        float(ref_row[feat_name]),
                        places=5,
                        msg=f"Mismatch on {ref_row['user_session']}.{feat_name}",
                    )

    # Test C: gold_kpi_hourly from real Silver reconciled with Silver events & sessions
    def test_c_kpi_hourly_from_real_silver_matches_reference(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = GoldConfig(lakehouse_root=Path(td))
            kpi_df, _ = build_gold_kpi_hourly(self.real_silver_events, self.real_silver_sessions)
            write_gold_kpi_hourly(self.spark, kpi_df, str(cfg.gold_kpi_hourly_path))
            reloaded = self.spark.read.format("delta").load(str(cfg.gold_kpi_hourly_path))
            self.assertEqual(reloaded.count(), 1)
            row = reloaded.collect()[0]
            self.assertEqual(row["views_count"], 497)
            self.assertEqual(row["cart_count"], 3)
            self.assertEqual(row["purchase_count"], 5)
            self.assertEqual(row["active_sessions"], 215)
            self.assertEqual(row["sessions_with_cart"], 3)
            self.assertEqual(row["converted_sessions"], 5)
            self.assertEqual(row["sessions_cart_and_purchase"], 1)
            self.assertAlmostEqual(row["cart_to_purchase_rate"], round(1 / 3, 6))
            self.assertAlmostEqual(row["conversion_rate"], round(5 / 215, 6))

            rep = validate_gold_kpi_hourly(reloaded, cfg, self.real_silver_events)
            self.assertTrue(rep["success"], rep["rules_failed"])

    # Test D: Idempotent double run from real Silver into isolated Gold root
    def test_d_idempotent_double_run_from_real_silver(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_root = Path(td)
            # Point Gold outputs to temp dir while reading real Silver tables directly
            # by creating symlinks for silver/ inside tmp_root (read-only)
            (tmp_root / "silver").symlink_to(REAL_SILVER_ROOT / "silver", target_is_directory=True)
            cfg = GoldConfig(lakehouse_root=tmp_root, shuffle_partitions=2, log_level="ERROR")
            runner = GoldLakehouseRunner(cfg, spark=self.spark)
            s1 = runner.run(run_quality=True)
            s2 = runner.run(run_quality=True)

            self.assertEqual(s1["gold_funnel_cube"]["persisted_total_rows"], s2["gold_funnel_cube"]["persisted_total_rows"])
            self.assertEqual(s1["gold_session_features"]["persisted_total_rows"], s2["gold_session_features"]["persisted_total_rows"])
            self.assertEqual(s1["gold_kpi_hourly"]["persisted_total_rows"], s2["gold_kpi_hourly"]["persisted_total_rows"])
            for tbl in ("gold_funnel_cube", "gold_session_features", "gold_kpi_hourly"):
                self.assertTrue(s2["quality"][tbl]["success"], s2["quality"][tbl]["rules_failed"])

    # Test E: Targeted period recomputation updates only target period and preserves others
    def test_e_targeted_period_recomputation_preserves_other_periods(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp_root = Path(td)
            cfg = GoldConfig(lakehouse_root=tmp_root, shuffle_partitions=2, log_level="ERROR")
            now = datetime(2026, 12, 30, 1, 0, 0, tzinfo=timezone.utc)

            rows_initial = [
                (_ts("2019-10-01 00:00:00"), "view", 10, 100, "cat1", "b1", 100.0, _h("u1"), _h("s1"), "t", 0, 0, now, now, "VALID"),
                (_ts("2019-10-01 00:05:00"), "cart", 10, 100, "cat1", "b1", 100.0, _h("u1"), _h("s1"), "t", 0, 1, now, now, "VALID"),
                (_ts("2019-10-01 06:00:00"), "view", 20, 100, "cat2", "b2", 250.0, _h("u2"), _h("s2"), "t", 0, 2, now, now, "VALID"),
                (_ts("2019-10-01 06:05:00"), "cart", 20, 100, "cat2", "b2", 250.0, _h("u2"), _h("s2"), "t", 0, 3, now, now, "VALID"),
                (_ts("2019-10-01 06:10:00"), "purchase", 20, 100, "cat2", "b2", 250.0, _h("u2"), _h("s2"), "t", 0, 4, now, now, "VALID"),
            ]
            ev1 = self.spark.createDataFrame(rows_initial, schema=SILVER_EVENTS_TEST_SCHEMA)
            ss1, _ = build_silver_sessions(ev1, inactivity_timeout_seconds=1800)
            ev1.write.format("delta").mode("overwrite").save(str(cfg.silver_events_path))
            ss1.write.format("delta").mode("overwrite").save(str(cfg.silver_sessions_path))

            runner = GoldLakehouseRunner(cfg, spark=self.spark)
            runner.run(run_quality=True)

            kpi_h6_before = (
                self.spark.read.format("delta")
                .load(str(cfg.gold_kpi_hourly_path))
                .filter("hour_timestamp = TIMESTAMP '2019-10-01 06:00:00'")
                .collect()[0]
            )
            cube_h6_before = (
                self.spark.read.format("delta")
                .load(str(cfg.gold_funnel_cube_path))
                .filter("hour_timestamp = TIMESTAMP '2019-10-01 06:00:00'")
                .collect()[0]
            )

            # Inject a new purchase in hour 00:00 (s1 converts within H=7200s)
            rows_updated = rows_initial + [
                (_ts("2019-10-01 00:15:00"), "purchase", 10, 100, "cat1", "b1", 100.0, _h("u1"), _h("s1"), "t", 0, 5, now, now, "VALID"),
            ]
            ev2 = self.spark.createDataFrame(rows_updated, schema=SILVER_EVENTS_TEST_SCHEMA)
            ss2, _ = build_silver_sessions(ev2, inactivity_timeout_seconds=1800)
            ev2.write.format("delta").mode("overwrite").save(str(cfg.silver_events_path))
            ss2.write.format("delta").mode("overwrite").save(str(cfg.silver_sessions_path))

            runner.run(
                period_start="2019-10-01 00:00:00",
                period_end="2019-10-01 01:00:00",
                run_quality=True,
            )

            kpi_h0 = (
                self.spark.read.format("delta")
                .load(str(cfg.gold_kpi_hourly_path))
                .filter("hour_timestamp = TIMESTAMP '2019-10-01 00:00:00'")
                .collect()[0]
            )
            kpi_h6_after = (
                self.spark.read.format("delta")
                .load(str(cfg.gold_kpi_hourly_path))
                .filter("hour_timestamp = TIMESTAMP '2019-10-01 06:00:00'")
                .collect()[0]
            )
            cube_h6_after = (
                self.spark.read.format("delta")
                .load(str(cfg.gold_funnel_cube_path))
                .filter("hour_timestamp = TIMESTAMP '2019-10-01 06:00:00'")
                .collect()[0]
            )
            # Hour 00 updated; Hour 06 completely untouched
            self.assertEqual(kpi_h0["purchase_count"], 1)
            self.assertAlmostEqual(kpi_h0["total_purchase_value"], 100.0)
            self.assertEqual(kpi_h6_after["processing_timestamp"], kpi_h6_before["processing_timestamp"])
            self.assertEqual(cube_h6_after["processing_timestamp"], cube_h6_before["processing_timestamp"])


if __name__ == "__main__":
    unittest.main()
