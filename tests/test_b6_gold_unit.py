"""Unit tests for Delta Lake Gold layer (Ticket B6).

Covers all 16 unit test scenarios required by Ticket B6 using small controlled
synthetic datasets (no full REES46 load, no writes to production `/opt/lakehouse`).
"""

from __future__ import annotations

import hashlib
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session
from streaming.lakehouse.gold.aggregations import assert_no_raw_identifiers
from streaming.lakehouse.gold.config import GOLD_BASE_MODEL_FEATURES, GoldConfig
from streaming.lakehouse.gold.funnel_cube import GOLD_FUNNEL_CUBE_SCHEMA, build_gold_funnel_cube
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
from streaming.lakehouse.gold.hourly_kpis import GOLD_KPI_HOURLY_SCHEMA, build_gold_kpi_hourly
from streaming.lakehouse.gold.session_features import (
    GOLD_SESSION_FEATURES_SCHEMA,
    build_gold_session_features,
)
from streaming.lakehouse.silver.sessionizer import build_silver_sessions

SILVER_EVENTS_TEST_SCHEMA = StructType(
    [
        StructField("event_time", TimestampType(), False),
        StructField("event_type", StringType(), False),
        StructField("product_id", LongType(), False),
        StructField("category_id", LongType(), True),
        StructField("category_code", StringType(), True),
        StructField("brand", StringType(), True),
        StructField("price", DoubleType(), False),
        StructField("user_id_hash", StringType(), False),
        StructField("user_session_hash", StringType(), False),
        StructField("source_topic", StringType(), False),
        StructField("source_partition", IntegerType(), False),
        StructField("source_offset", LongType(), False),
        StructField("ingestion_timestamp", TimestampType(), False),
        StructField("processing_timestamp", TimestampType(), False),
        StructField("quality_status", StringType(), False),
    ]
)


def _h(val: str) -> str:
    return hashlib.sha256(val.encode("utf-8")).hexdigest()


def _ts(iso_str: str) -> datetime:
    return datetime.strptime(iso_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)


class TestB6GoldUnit(unittest.TestCase):
    """Covers all 16 unit test scenarios for Ticket B6."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="b6_unit_"))
        cfg = DeltaLakeConfig(
            app_name="b6-gold-unit-tests",
            lakehouse_root=tmp,
            shuffle_partitions=2,
            log_level="ERROR",
        )
        cls.spark = build_delta_spark_session(cfg, with_kafka=False)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def _make_silver(
        self,
        events: list[tuple[str, str, int, str | None, str | None, float, str, str]],
        inactivity_timeout: int = 1800,
    ) -> tuple[DataFrame, DataFrame]:
        """Build synthetic pseudonymized `(silver_events, silver_sessions)` pair."""
        now = datetime(2026, 12, 30, 1, 0, 0, tzinfo=timezone.utc)
        rows = []
        for idx, (ts_s, et, pid, cat, brand, price, uid_raw, sess_raw) in enumerate(events):
            rows.append(
                (
                    _ts(ts_s),
                    et,
                    int(pid),
                    100,
                    cat,
                    brand,
                    float(price),
                    _h(f"u:{uid_raw}"),
                    _h(f"s:{sess_raw}"),
                    "ecommerce.raw.events",
                    0,
                    idx,
                    now,
                    now,
                    "VALID",
                )
            )
        ev_df = self.spark.createDataFrame(rows, schema=SILVER_EVENTS_TEST_SCHEMA)
        sess_df, _ = build_silver_sessions(ev_df, inactivity_timeout_seconds=inactivity_timeout)
        return ev_df, sess_df

    # 1. Funnel counts (no invented remove_from_cart)
    def test_01_funnel_counts(self) -> None:
        ev, ss = self._make_silver(
            [
                ("2019-10-01 10:00:00", "view", 1, "electronics.smartphone", "samsung", 100.0, "u1", "s1"),
                ("2019-10-01 10:01:00", "view", 2, "electronics.smartphone", "samsung", 200.0, "u1", "s1"),
                ("2019-10-01 10:02:00", "cart", 1, "electronics.smartphone", "samsung", 100.0, "u1", "s1"),
                ("2019-10-01 10:03:00", "purchase", 1, "electronics.smartphone", "samsung", 100.0, "u1", "s1"),
                ("2019-10-01 10:05:00", "view", 1, "electronics.smartphone", "samsung", 100.0, "u2", "s2"),
            ]
        )
        cube, m = build_gold_funnel_cube(ev, ss)
        self.assertEqual(m["gold_funnel_cube_rows"], 1)
        self.assertNotIn("remove_from_cart_count", cube.columns)
        row = cube.collect()[0]
        self.assertEqual(row["views_count"], 3)
        self.assertEqual(row["cart_count"], 1)
        self.assertEqual(row["purchase_count"], 1)
        self.assertEqual(row["active_sessions"], 2)
        self.assertEqual(row["sessions_with_view"], 2)
        self.assertEqual(row["sessions_with_cart"], 1)
        self.assertEqual(row["sessions_with_purchase"], 1)

    # 2. Conversion rates strictly in [0, 1] even with direct purchases (no cart)
    def test_02_conversion_rates(self) -> None:
        ev, ss = self._make_silver(
            [
                # s1: view -> cart -> purchase
                ("2019-10-01 10:00:00", "view", 1, "electronics", "apple", 500.0, "u1", "s1"),
                ("2019-10-01 10:01:00", "cart", 1, "electronics", "apple", 500.0, "u1", "s1"),
                ("2019-10-01 10:02:00", "purchase", 1, "electronics", "apple", 500.0, "u1", "s1"),
                # s2: view -> cart (no purchase)
                ("2019-10-01 10:03:00", "view", 1, "electronics", "apple", 500.0, "u2", "s2"),
                ("2019-10-01 10:04:00", "cart", 1, "electronics", "apple", 500.0, "u2", "s2"),
                # s3 & s4: direct view -> purchase without cart!
                ("2019-10-01 10:05:00", "view", 1, "electronics", "apple", 500.0, "u3", "s3"),
                ("2019-10-01 10:06:00", "purchase", 1, "electronics", "apple", 500.0, "u3", "s3"),
                ("2019-10-01 10:07:00", "view", 1, "electronics", "apple", 500.0, "u4", "s4"),
                ("2019-10-01 10:08:00", "purchase", 1, "electronics", "apple", 500.0, "u4", "s4"),
            ]
        )
        cube, _ = build_gold_funnel_cube(ev, ss)
        row = cube.collect()[0]
        # 2 of 4 viewing sessions added to cart => 0.5
        self.assertAlmostEqual(row["view_to_cart_rate"], 0.5)
        # 1 of 2 cart sessions also purchased (direct purchases do NOT inflate > 1.0!) => 0.5
        self.assertAlmostEqual(row["cart_to_purchase_rate"], 0.5)
        # 3 of 4 active sessions purchased => 0.75
        self.assertAlmostEqual(row["conversion_rate"], 0.75)

    # 3. Zero denominators MUST return NULL (never 0.0)
    def test_03_zero_denominators_return_null(self) -> None:
        ev, ss = self._make_silver(
            [
                # View only => sessions_with_cart == 0 => cart_to_purchase_rate MUST be None
                ("2019-10-01 10:00:00", "view", 1, "cat_a", "brand_a", 50.0, "u1", "s1"),
                # Cart only => sessions_with_view == 0 => view_to_cart_rate MUST be None
                ("2019-10-01 10:01:00", "cart", 2, "cat_b", "brand_b", 60.0, "u2", "s2"),
            ]
        )
        cube, _ = build_gold_funnel_cube(ev, ss)
        by_cat = {r["category_code"]: r for r in cube.collect()}
        self.assertEqual(by_cat["cat_a"]["view_to_cart_rate"], 0.0)
        self.assertIsNone(by_cat["cat_a"]["cart_to_purchase_rate"])
        self.assertIsNone(by_cat["cat_b"]["view_to_cart_rate"])
        self.assertEqual(by_cat["cat_b"]["cart_to_purchase_rate"], 0.0)

    # 4. Dimensions preserve NULL without fabricating values or double-counting
    def test_04_funnel_dimensions_and_null_handling(self) -> None:
        ev, ss = self._make_silver(
            [
                ("2019-10-01 10:00:00", "view", 1, None, None, 10.0, "u1", "s1"),
                ("2019-10-01 10:01:00", "view", 2, None, "xiaomi", 20.0, "u1", "s1"),
                ("2019-10-01 11:00:00", "view", 3, "electronics", "apple", 300.0, "u2", "s2"),
            ]
        )
        cube, _ = build_gold_funnel_cube(ev, ss)
        rows = cube.collect()
        self.assertEqual(len(rows), 3)
        self.assertEqual(sum(r["views_count"] for r in rows), 3)
        null_rows = [r for r in rows if r["category_code"] is None and r["brand"] is None]
        self.assertEqual(len(null_rows), 1)
        self.assertEqual(len({r["cube_key_hash"] for r in rows}), 3)

    # 5. Hourly KPIs distinguish sessions from events & reconcile totals
    def test_05_hourly_kpis_computation(self) -> None:
        ev, ss = self._make_silver(
            [
                ("2019-10-01 08:00:00", "view", 10, "c", "b", 100.0, "u1", "s1"),
                ("2019-10-01 08:01:00", "view", 11, "c", "b", 200.0, "u1", "s1"),
                ("2019-10-01 08:02:00", "cart", 11, "c", "b", 200.0, "u1", "s1"),
                ("2019-10-01 08:05:00", "purchase", 11, "c", "b", 200.0, "u1", "s1"),
                ("2019-10-01 09:00:00", "view", 12, "c", "b", 50.0, "u2", "s2"),
            ]
        )
        kpi, m = build_gold_kpi_hourly(ev, ss)
        self.assertEqual(m["gold_kpi_hourly_rows"], 2)
        rows = kpi.orderBy("hour_timestamp").collect()
        h8, h9 = rows[0], rows[1]
        self.assertEqual(h8["views_count"], 2)
        self.assertEqual(h8["active_sessions"], 1)
        self.assertEqual(h8["sessions_with_cart"], 1)
        self.assertEqual(h8["converted_sessions"], 1)
        self.assertEqual(h8["unique_products_viewed"], 2)
        self.assertAlmostEqual(h8["average_view_price"], 150.0)
        self.assertAlmostEqual(h8["total_purchase_value"], 200.0)
        self.assertAlmostEqual(h8["conversion_rate"], 1.0)
        self.assertEqual(h9["views_count"], 1)
        self.assertIsNone(h9["cart_to_purchase_rate"])
        self.assertAlmostEqual(h9["total_purchase_value"], 0.0)

    # 6. Exact 9 A3 causal features, no constant features, no raw IDs
    def test_06_session_features_nine_causal_variables(self) -> None:
        ev, ss = self._make_silver(
            [
                ("2019-10-01 08:00:00", "view", 10, "c", "b", 100.0, "u1", "s1"),
                ("2019-10-01 08:01:00", "view", 20, "c", "b", 200.0, "u1", "s1"),
                ("2019-10-01 08:02:00", "cart", 20, "c", "b", 200.0, "u1", "s1"),
                # Anchor event 3h later so T_max - t0 >= 7200s
                ("2019-10-01 12:00:00", "view", 99, "c", "b", 10.0, "u9", "s9"),
            ]
        )
        feat, _ = build_gold_session_features(ev, ss, GoldConfig())
        for col_name in GOLD_BASE_MODEL_FEATURES:
            self.assertIn(col_name, feat.columns)
        # Constant A3 columns and raw IDs MUST NOT appear
        self.assertNotIn("cart_count", feat.columns)
        self.assertNotIn("unique_products_added", feat.columns)
        self.assertNotIn("user_id", feat.columns)
        self.assertNotIn("user_session", feat.columns)

        row = feat.collect()[0]
        self.assertEqual(row["view_count"], 2)
        self.assertEqual(row["unique_products_viewed"], 2)
        self.assertAlmostEqual(row["session_duration"], 120.0)
        self.assertAlmostEqual(row["average_view_price"], 150.0)
        self.assertAlmostEqual(row["total_cart_value"], 200.0)
        self.assertEqual(row["session_start_hour"], 8)
        self.assertEqual(row["session_day_of_week"], 1)  # 2019-10-01 is Tuesday (1)
        self.assertEqual(row["has_pre_cart_view"], 1)
        self.assertEqual(row["has_zero_price_cart"], 0)
        self.assertEqual(row["target_purchased"], 0)

    # 7. Horizon H = 7200s boundary rules (pre-t0 ignored, exact H=7200 positive, H+1 negative)
    def test_07_horizon_h_7200_rules(self) -> None:
        ev, ss = self._make_silver(
            [
                # s_in_h: purchase at t0 + 7200s => target = 1
                ("2019-10-01 00:00:00", "cart", 1, "c", "b", 50.0, "u1", "s_in_h"),
                ("2019-10-01 02:00:00", "purchase", 1, "c", "b", 50.0, "u1", "s_in_h"),
                # s_late: purchase at t0 + 7201s => target = 0 (within same long inactivity window)
                ("2019-10-01 00:00:00", "cart", 2, "c", "b", 50.0, "u2", "s_late"),
                ("2019-10-01 02:00:01", "purchase", 2, "c", "b", 50.0, "u2", "s_late"),
                # s_pre: purchase BEFORE t0 only => ignored => target = 0
                ("2019-10-01 00:00:00", "purchase", 3, "c", "b", 50.0, "u3", "s_pre"),
                ("2019-10-01 00:05:00", "cart", 3, "c", "b", 50.0, "u3", "s_pre"),
                # T_max anchor well past H
                ("2019-10-01 06:00:00", "view", 99, "c", "b", 10.0, "u9", "s9"),
            ],
            inactivity_timeout=10000,
        )
        feat, _ = build_gold_session_features(ev, ss, GoldConfig())
        by_sess = {r["user_session_hash"]: r["target_purchased"] for r in feat.collect()}
        self.assertEqual(by_sess[_h("s:s_in_h")], 1)
        self.assertEqual(by_sess[_h("s:s_late")], 0)
        self.assertEqual(by_sess[_h("s:s_pre")], 0)

    # 8. Right-censored negative sessions excluded; confirmed positive kept
    def test_08_right_censored_sessions_excluded(self) -> None:
        ev, ss = self._make_silver(
            [
                # Observed negative (t0=00:00, T_max=03:00 => 10800s >= 7200s) => KEPT (0)
                ("2019-10-01 00:00:00", "cart", 1, "c", "b", 50.0, "u1", "s_obs_neg"),
                # Right-censored negative (t0=02:00, T_max=03:00 => 3600s < 7200s) => EXCLUDED
                ("2019-10-01 02:00:00", "cart", 2, "c", "b", 50.0, "u2", "s_censored"),
                # Confirmed positive inside tail window (t0=02:30, purchase=02:45, T_max=03:00) => KEPT (1)
                ("2019-10-01 02:30:00", "cart", 3, "c", "b", 50.0, "u3", "s_pos_tail"),
                ("2019-10-01 02:45:00", "purchase", 3, "c", "b", 50.0, "u3", "s_pos_tail"),
                # T_max = 03:00:00
                ("2019-10-01 03:00:00", "view", 99, "c", "b", 10.0, "u9", "s9"),
            ]
        )
        feat, m = build_gold_session_features(ev, ss, GoldConfig())
        self.assertEqual(m["censored_sessions_excluded"], 1)
        self.assertEqual(m["gold_session_features_rows"], 2)
        by_sess = {r["user_session_hash"]: r["target_purchased"] for r in feat.collect()}
        self.assertIn(_h("s:s_obs_neg"), by_sess)
        self.assertIn(_h("s:s_pos_tail"), by_sess)
        self.assertNotIn(_h("s:s_censored"), by_sess)

    # 9. Strict t0 causality: post-t0 views/carts NEVER leak into features
    def test_09_t0_strictly_respected(self) -> None:
        ev, ss = self._make_silver(
            [
                ("2019-10-01 00:00:00", "view", 1, "c", "b", 100.0, "u1", "s1"),
                ("2019-10-01 00:01:00", "cart", 1, "c", "b", 100.0, "u1", "s1"),  # t0 = 00:01:00
                # Post-t0 events that MUST NOT affect causal features:
                ("2019-10-01 00:05:00", "view", 2, "c", "b", 999.0, "u1", "s1"),
                ("2019-10-01 00:06:00", "cart", 2, "c", "b", 999.0, "u1", "s1"),
                ("2019-10-01 00:07:00", "purchase", 1, "c", "b", 100.0, "u1", "s1"),
            ]
        )
        feat, _ = build_gold_session_features(ev, ss, GoldConfig())
        row = feat.collect()[0]
        # Silver session has view_count=2, duration=420s, total_cart_value=1099.
        # Causal Gold feature at t0 MUST have view_count=1, duration=60s, avg_view=100, cart_val=100!
        self.assertEqual(row["view_count"], 1)
        self.assertEqual(row["unique_products_viewed"], 1)
        self.assertAlmostEqual(row["session_duration"], 60.0)
        self.assertAlmostEqual(row["average_view_price"], 100.0)
        self.assertAlmostEqual(row["total_cart_value"], 100.0)
        self.assertEqual(row["target_purchased"], 1)
        self.assertLessEqual(row["max_feature_event_time"], row["t0_first_cart_time"])

    # 10. Temporal leakage detection in Gold validator
    def test_10_temporal_leakage_detected_by_validator(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = GoldConfig(lakehouse_root=Path(td))
            ev, ss = self._make_silver(
                [
                    ("2019-10-01 00:00:00", "view", 1, "c", "b", 100.0, "u1", "s1"),
                    ("2019-10-01 00:01:00", "cart", 1, "c", "b", 100.0, "u1", "s1"),
                    ("2019-10-01 00:02:00", "purchase", 1, "c", "b", 100.0, "u1", "s1"),
                ]
            )
            feat, _ = build_gold_session_features(ev, ss, cfg)
            # Simulate a temporal leak by pushing max_feature_event_time after t0
            leaked = feat.withColumn(
                "max_feature_event_time",
                F.expr("t0_first_cart_time + INTERVAL 10 SECONDS"),
            )
            rep = validate_gold_session_features(leaked, cfg)
            self.assertFalse(rep["success"])
            self.assertTrue(any("temporal_leakage" in r for r in rep["rules_failed"]))

    # 11. Chronological splits match exact A3 boundaries
    def test_11_chronological_splits_a3_boundaries(self) -> None:
        ev, ss = self._make_silver(
            [
                ("2019-10-20 23:59:50", "cart", 1, "c", "b", 10.0, "u1", "s_tr"),
                ("2019-10-21 00:00:00", "cart", 1, "c", "b", 10.0, "u2", "s_va"),
                ("2019-10-26 00:00:00", "cart", 1, "c", "b", 10.0, "u3", "s_te"),
                ("2019-10-31 00:00:00", "cart", 1, "c", "b", 10.0, "u4", "s_rc"),
                ("2019-10-31 00:05:00", "purchase", 1, "c", "b", 10.0, "u4", "s_rc"),
                ("2019-10-31 23:59:59", "view", 9, "c", "b", 10.0, "u9", "s9"),
            ]
        )
        feat, _ = build_gold_session_features(ev, ss, GoldConfig())
        by_sess = {r["user_session_hash"]: r["temporal_split"] for r in feat.collect()}
        self.assertEqual(by_sess[_h("s:s_tr")], "train")
        self.assertEqual(by_sess[_h("s:s_va")], "validation")
        self.assertEqual(by_sess[_h("s:s_te")], "test")
        self.assertEqual(by_sess[_h("s:s_rc")], "right_censor_margin")

    # 12. Multi-user session exclusion & duplicate detection
    def test_12_duplicate_detection_and_multi_user_exclusion(self) -> None:
        ev, ss = self._make_silver(
            [
                # Two distinct users sharing same raw session => MULTI_USER_SPLIT => excluded from ML
                ("2019-10-01 00:00:00", "cart", 1, "c", "b", 10.0, "u1", "shared_s"),
                ("2019-10-01 00:01:00", "purchase", 1, "c", "b", 10.0, "u1", "shared_s"),
                ("2019-10-01 00:00:30", "cart", 1, "c", "b", 10.0, "u2", "shared_s"),
                ("2019-10-01 00:01:30", "purchase", 1, "c", "b", 10.0, "u2", "shared_s"),
                # Clean single-user session
                ("2019-10-01 00:02:00", "cart", 2, "c", "b", 20.0, "u3", "clean_s"),
                ("2019-10-01 00:03:00", "purchase", 2, "c", "b", 20.0, "u3", "clean_s"),
            ]
        )
        feat, m = build_gold_session_features(ev, ss, GoldConfig())
        self.assertEqual(m["multi_user_sessions_excluded"], 2)
        self.assertEqual(m["gold_session_features_rows"], 1)
        self.assertEqual(feat.select("session_id_hash").distinct().count(), 1)

    # 13. Key validation & guardrail against raw personal identifiers
    def test_13_keys_and_raw_identifier_guardrails(self) -> None:
        bad_df = self.spark.createDataFrame([(123, "raw-sess")], ["user_id", "user_session"])
        with self.assertRaises(ValueError):
            assert_no_raw_identifiers(bad_df, "test_guard")

    # 14. Idempotence of Delta MERGE writers for all 3 Gold tables
    def test_14_idempotent_gold_delta_merges(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = GoldConfig(lakehouse_root=Path(td))
            ev, ss = self._make_silver(
                [
                    ("2019-10-01 00:00:00", "view", 1, "electronics", "samsung", 100.0, "u1", "s1"),
                    ("2019-10-01 00:01:00", "cart", 1, "electronics", "samsung", 100.0, "u1", "s1"),
                    ("2019-10-01 00:02:00", "purchase", 1, "electronics", "samsung", 100.0, "u1", "s1"),
                ]
            )
            f_df, _ = build_gold_funnel_cube(ev, ss)
            s_df, _ = build_gold_session_features(ev, ss, cfg)
            k_df, _ = build_gold_kpi_hourly(ev, ss)

            c1 = write_gold_funnel_cube(self.spark, f_df, str(cfg.gold_funnel_cube_path))
            c2 = write_gold_funnel_cube(self.spark, f_df, str(cfg.gold_funnel_cube_path))
            self.assertEqual((c1, c2), (1, 1))

            sf1 = write_gold_session_features(self.spark, s_df, str(cfg.gold_session_features_path))
            sf2 = write_gold_session_features(self.spark, s_df, str(cfg.gold_session_features_path))
            self.assertEqual((sf1, sf2), (1, 1))

            k1 = write_gold_kpi_hourly(self.spark, k_df, str(cfg.gold_kpi_hourly_path))
            k2 = write_gold_kpi_hourly(self.spark, k_df, str(cfg.gold_kpi_hourly_path))
            self.assertEqual((k1, k2), (1, 1))

    # 15. Late event correction & targeted period recomputation leaves other periods untouched
    def test_15_late_event_targeted_period_recomputation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = GoldConfig(lakehouse_root=root, shuffle_partitions=2, log_level="ERROR")

            # Initial Silver: Hour 00 has cart (no purchase yet), Hour 05 has view+cart+purchase
            base_events = [
                ("2019-10-01 00:00:00", "view", 1, "electronics", "samsung", 100.0, "u1", "s1"),
                ("2019-10-01 00:05:00", "cart", 1, "electronics", "samsung", 100.0, "u1", "s1"),
                ("2019-10-01 05:00:00", "view", 2, "appliances", "lg", 300.0, "u2", "s2"),
                ("2019-10-01 05:05:00", "cart", 2, "appliances", "lg", 300.0, "u2", "s2"),
                ("2019-10-01 05:10:00", "purchase", 2, "appliances", "lg", 300.0, "u2", "s2"),
            ]
            ev1, ss1 = self._make_silver(base_events)
            ev1.write.format("delta").mode("overwrite").save(str(cfg.silver_events_path))
            ss1.write.format("delta").mode("overwrite").save(str(cfg.silver_sessions_path))

            runner = GoldLakehouseRunner(cfg, spark=self.spark)
            runner.run(run_quality=False)

            h5_before = (
                self.spark.read.format("delta")
                .load(str(cfg.gold_kpi_hourly_path))
                .filter("hour_timestamp = TIMESTAMP '2019-10-01 05:00:00'")
                .collect()[0]
            )

            # Late purchase arrives for s1 at 00:20:00 (within H=7200s!)
            updated_events = base_events + [
                ("2019-10-01 00:20:00", "purchase", 1, "electronics", "samsung", 100.0, "u1", "s1"),
            ]
            ev2, ss2 = self._make_silver(updated_events)
            ev2.write.format("delta").mode("overwrite").save(str(cfg.silver_events_path))
            ss2.write.format("delta").mode("overwrite").save(str(cfg.silver_sessions_path))

            # Recompute ONLY [00:00:00, 01:00:00)
            runner.run(
                period_start="2019-10-01 00:00:00",
                period_end="2019-10-01 01:00:00",
                run_quality=False,
            )

            kpi_after = self.spark.read.format("delta").load(str(cfg.gold_kpi_hourly_path))
            h0_after = kpi_after.filter("hour_timestamp = TIMESTAMP '2019-10-01 00:00:00'").collect()[0]
            h5_after = kpi_after.filter("hour_timestamp = TIMESTAMP '2019-10-01 05:00:00'").collect()[0]
            self.assertEqual(h0_after["purchase_count"], 1)
            self.assertAlmostEqual(h0_after["cart_to_purchase_rate"], 1.0)
            # Hour 05 untouched (exact same processing_timestamp!)
            self.assertEqual(h5_after["processing_timestamp"], h5_before["processing_timestamp"])

            sf_after = self.spark.read.format("delta").load(str(cfg.gold_session_features_path))
            by_sess = {r["user_session_hash"]: r["target_purchased"] for r in sf_after.collect()}
            self.assertEqual(by_sess[_h("s:s1")], 1)
            self.assertEqual(by_sess[_h("s:s2")], 1)

    # 16. Delta schemas, Great Expectations JSON+HTML reports, & checkpoint isolation
    def test_16_delta_schemas_and_ge_reports(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = GoldConfig(lakehouse_root=Path(td))
            ev, ss = self._make_silver(
                [
                    ("2019-10-01 00:00:00", "view", 1, "electronics", "samsung", 100.0, "u1", "s1"),
                    ("2019-10-01 00:01:00", "cart", 1, "electronics", "samsung", 100.0, "u1", "s1"),
                    ("2019-10-01 00:02:00", "purchase", 1, "electronics", "samsung", 100.0, "u1", "s1"),
                ]
            )
            f_df, _ = build_gold_funnel_cube(ev, ss)
            s_df, _ = build_gold_session_features(ev, ss, cfg)
            k_df, _ = build_gold_kpi_hourly(ev, ss)

            self.assertEqual(f_df.columns, [f.name for f in GOLD_FUNNEL_CUBE_SCHEMA])
            self.assertEqual(s_df.columns, [f.name for f in GOLD_SESSION_FEATURES_SCHEMA])
            self.assertEqual(k_df.columns, [f.name for f in GOLD_KPI_HOURLY_SCHEMA])

            r1 = validate_gold_funnel_cube(f_df, cfg, ev)
            r2 = validate_gold_session_features(s_df, cfg)
            r3 = validate_gold_kpi_hourly(k_df, cfg, ev)
            self.assertTrue(r1["success"], r1["rules_failed"])
            self.assertTrue(r2["success"], r2["rules_failed"])
            self.assertTrue(r3["success"], r3["rules_failed"])
            self.assertTrue(Path(r1["html_report_path"]).is_file())
            self.assertTrue(Path(r2["html_report_path"]).is_file())
            self.assertTrue(Path(r3["html_report_path"]).is_file())

            # Checkpoint isolation from B3, B4, B5
            prod_cfg = GoldConfig(lakehouse_root=Path("/opt/lakehouse"))
            ckpts = {
                str(prod_cfg.checkpoint_funnel_cube_dir).replace("\\", "/"),
                str(prod_cfg.checkpoint_session_features_dir).replace("\\", "/"),
                str(prod_cfg.checkpoint_kpi_hourly_dir).replace("\\", "/"),
            }
            self.assertEqual(len(ckpts), 3)
            for c in ckpts:
                self.assertNotIn("checkpoints/spark", c)
                self.assertNotIn("bronze_", c)
                self.assertNotIn("silver_", c)


if __name__ == "__main__":
    unittest.main()
