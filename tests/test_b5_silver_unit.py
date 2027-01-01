"""Unit tests for Delta Lake Silver layer, HMAC-SHA256, CDC, sessions, and GE (B5).

Covers all 16 unit test scenarios required by Ticket B5.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from streaming.lakehouse.bronze_writer import (
    prepare_bronze_events_df,
    prepare_bronze_products_cdc_df,
)
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session
from streaming.lakehouse.silver.config import SilverConfig
from streaming.lakehouse.silver.events_cleaner import clean_bronze_events
from streaming.lakehouse.silver.hmac_pseudonymizer import (
    HmacSecretError,
    pseudonymize_value,
    validate_hmac_secret,
)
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
    write_silver_events_idempotent,
    write_silver_sessions_idempotent,
)

TEST_SECRET = b"a" * 64
OTHER_SECRET = b"b" * 64

KAFKA_RAW_SCHEMA = StructType(
    [
        StructField("key", StringType(), True),
        StructField("value", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", LongType(), True),
        StructField("offset", LongType(), True),
        StructField("timestamp", TimestampType(), True),
    ]
)


class TestB5SilverUnit(unittest.TestCase):
    """Covers all 16 unit test scenarios for Ticket B5."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="b5_unit_"))
        cfg = DeltaLakeConfig(
            app_name="b5-unit-tests",
            lakehouse_root=tmp,
            shuffle_partitions=2,
            log_level="ERROR",
        )
        cls.spark = build_delta_spark_session(cfg, with_kafka=False)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def _raw_df(self, rows: list[tuple]) -> object:
        now = datetime(2026, 12, 30, 0, 0, 0, tzinfo=timezone.utc)
        prepared = [(k, v, t, int(p), int(o), now) for (k, v, t, p, o) in rows]
        return self.spark.createDataFrame(prepared, schema=KAFKA_RAW_SCHEMA)

    def _ev_json(
        self,
        ts: str = "2019-10-01 00:00:00 UTC",
        et: str = "view",
        pid: int = 100,
        price: float = 50.0,
        uid: int = 1001,
        sess: str = "sess-a",
        brand: str | None = "Samsung",
        cat_code: str | None = "electronics.smartphone",
    ) -> str:
        return json.dumps(
            {
                "event_time": ts,
                "event_type": et,
                "product_id": pid,
                "category_id": 2053013555631882655,
                "category_code": cat_code,
                "brand": brand,
                "price": price,
                "user_id": uid,
                "user_session": sess,
            }
        )

    def _cdc_row(self, op: str | None, pid: int, after: dict | None, lsn: int, ts_ms: int = 1798588656070) -> tuple:
        key = json.dumps({"schema": {"type": "struct"}, "payload": {"product_id": pid}})
        if op is None:
            return (key, None, "cdc.public.products", 0, lsn)
        val = json.dumps(
            {
                "schema": {"type": "struct"},
                "payload": {
                    "before": {"product_id": pid} if op == "d" else None,
                    "after": after,
                    "source": {
                        "version": "3.0.0.Final",
                        "connector": "postgresql",
                        "name": "cdc",
                        "ts_ms": ts_ms,
                        "snapshot": "false",
                        "db": "ecommerce",
                        "schema": "public",
                        "table": "products",
                        "txId": lsn,
                        "lsn": lsn,
                    },
                    "op": op,
                    "ts_ms": ts_ms,
                },
            }
        )
        return (key, val, "cdc.public.products", 0, lsn)

    # 1. Bronze schema compatibility
    def test_01_bronze_schema_validation(self) -> None:
        bronze_ev = prepare_bronze_events_df(self._raw_df([("s", self._ev_json(), "ecommerce.raw.events", 0, 0)]))
        self.assertIn("record_status", bronze_ev.columns)
        self.assertIn("user_id", bronze_ev.columns)

    # 2. Cleaning types (brand lowercased, price rounded)
    def test_02_type_and_text_cleaning(self) -> None:
        bronze = prepare_bronze_events_df(self._raw_df([("s", self._ev_json(brand="  Samsung ", price=12.345), "ecommerce.raw.events", 0, 0)]))
        silver, q, _m = clean_bronze_events(bronze, SilverConfig(), TEST_SECRET)
        self.assertEqual(q.count(), 0)
        row = silver.collect()[0]
        self.assertEqual(row["brand"], "samsung")
        self.assertAlmostEqual(row["price"], 12.35)

    # 3. Timestamp normalization
    def test_03_timestamp_normalization(self) -> None:
        bronze = prepare_bronze_events_df(
            self._raw_df(
                [
                    ("s", self._ev_json(ts="2019-10-01 12:00:00 UTC"), "ecommerce.raw.events", 0, 0),
                    ("s", self._ev_json(ts="bad-ts"), "ecommerce.raw.events", 0, 1),
                ]
            )
        )
        silver, q, m = clean_bronze_events(bronze, SilverConfig(), TEST_SECRET)
        self.assertEqual(m["silver_events_rows"], 1)
        self.assertEqual(m["quarantined_rows"], 1)
        self.assertIn("invalid_or_missing_event_time", q.collect()[0]["error_reason"])
        self.assertIsNotNone(silver.collect()[0]["event_time"])

    # 4. Missing optional values preserved as NULL (never invented)
    def test_04_missing_values_handled(self) -> None:
        bronze = prepare_bronze_events_df(
            self._raw_df([("s", self._ev_json(brand="", cat_code=None), "ecommerce.raw.events", 0, 0)])
        )
        silver, _q, _m = clean_bronze_events(bronze, SilverConfig(), TEST_SECRET)
        row = silver.collect()[0]
        self.assertIsNone(row["brand"])
        self.assertIsNone(row["category_code"])

    # 5. Deduplication on (user_session_hash, product_id, event_time)
    def test_05_duplicate_detection_and_removal(self) -> None:
        ev = self._ev_json(ts="2019-10-01 01:00:00 UTC", pid=555, uid=1, sess="dup-s")
        bronze = prepare_bronze_events_df(
            self._raw_df([("dup-s", ev, "ecommerce.raw.events", 0, 0), ("dup-s", ev, "ecommerce.raw.events", 0, 1)])
        )
        silver, _q, m = clean_bronze_events(bronze, SilverConfig(), TEST_SECRET)
        self.assertEqual(m["duplicates_removed"], 1)
        self.assertEqual(silver.count(), 1)

    # 6. Price validation (zero, negative, above max -> quarantine)
    def test_06_price_validation_to_quarantine(self) -> None:
        bronze = prepare_bronze_events_df(
            self._raw_df(
                [
                    ("s", self._ev_json(pid=1, price=0.0), "ecommerce.raw.events", 0, 0),
                    ("s", self._ev_json(pid=2, price=-5.0), "ecommerce.raw.events", 0, 1),
                    ("s", self._ev_json(pid=3, price=99999.0), "ecommerce.raw.events", 0, 2),
                    ("s", self._ev_json(pid=4, price=150.0), "ecommerce.raw.events", 0, 3),
                ]
            )
        )
        silver, q, m = clean_bronze_events(bronze, SilverConfig(max_price_inclusive=10000.0), TEST_SECRET)
        self.assertEqual(m["silver_events_rows"], 1)
        self.assertEqual(m["quarantined_rows"], 3)
        reasons = {r["product_id"]: r["error_reason"] for r in q.collect()}
        self.assertIn("zero_price", reasons[1])
        self.assertIn("negative_price", reasons[2])
        self.assertIn("price_above_max_threshold", reasons[3])

    # 7. HMAC-SHA256 properties & secret hygiene validation
    def test_07_hmac_properties_and_secret_validation(self) -> None:
        h1 = pseudonymize_value(12345, TEST_SECRET)
        h2 = pseudonymize_value(12345, TEST_SECRET)
        h3 = pseudonymize_value(99999, TEST_SECRET)
        h4 = pseudonymize_value(12345, OTHER_SECRET)
        self.assertEqual(h1, h2)
        self.assertNotEqual(h1, h3)
        self.assertNotEqual(h1, h4)
        self.assertEqual(len(h1 or ""), 64)
        self.assertIsNone(pseudonymize_value(None, TEST_SECRET))
        self.assertIsNone(pseudonymize_value("   ", TEST_SECRET))

        with self.assertRaises(HmacSecretError):
            validate_hmac_secret(None)
        with self.assertRaises(HmacSecretError):
            validate_hmac_secret("")
        with self.assertRaises(HmacSecretError):
            validate_hmac_secret("CHANGE_ME_WITH_A_SECURE_SECRET")
        with self.assertRaises(HmacSecretError):
            validate_hmac_secret("too-short")

        # Verify SQL HMAC matches Python stdlib hmac EXACTLY
        bronze = prepare_bronze_events_df(self._raw_df([("sess-x", self._ev_json(uid=541312140, sess="sess-x"), "ecommerce.raw.events", 0, 0)]))
        silver, _q, _m = clean_bronze_events(bronze, SilverConfig(), TEST_SECRET)
        row = silver.collect()[0]
        self.assertEqual(row["user_id_hash"], pseudonymize_value(541312140, TEST_SECRET))
        self.assertEqual(row["user_session_hash"], pseudonymize_value("sess-x", TEST_SECRET))

    # 8. Raw identifiers strictly absent from Silver tables
    def test_08_raw_identifiers_absent_from_silver(self) -> None:
        bronze = prepare_bronze_events_df(self._raw_df([("s", self._ev_json(), "ecommerce.raw.events", 0, 0)]))
        silver, _q, _m = clean_bronze_events(bronze, SilverConfig(), TEST_SECRET)
        self.assertNotIn("user_id", silver.columns)
        self.assertNotIn("user_session", silver.columns)
        sessions, _sm = build_silver_sessions(silver, 1800)
        self.assertNotIn("user_id", sessions.columns)
        self.assertNotIn("user_session", sessions.columns)

    # 9. CDC c/u/d ordering (older LSN never overwrites newer)
    def test_09_cdc_create_update_delete_and_ordering(self) -> None:
        cdc_bronze = prepare_bronze_products_cdc_df(
            self._raw_df(
                [
                    self._cdc_row("c", 1, {"product_id": 1, "brand": "a", "price": 10.0, "currency": "EUR"}, lsn=10),
                    self._cdc_row("u", 1, {"product_id": 1, "brand": "b", "price": 20.0, "currency": "EUR"}, lsn=20),
                    self._cdc_row("u", 1, {"product_id": 1, "brand": "stale", "price": 5.0, "currency": "EUR"}, lsn=15),
                    self._cdc_row("c", 2, {"product_id": 2, "brand": "x", "price": 30.0, "currency": "EUR"}, lsn=10),
                    self._cdc_row("d", 2, None, lsn=30),
                ]
            )
        )
        updates, _q, m = build_silver_products_updates(cdc_bronze)
        self.assertEqual(m["distinct_products_updated"], 2)
        by_id = {r["product_id"]: r for r in updates.collect()}
        self.assertEqual(by_id[1]["brand"], "b")
        self.assertTrue(by_id[1]["is_active"])
        self.assertFalse(by_id[2]["is_active"])
        self.assertEqual(by_id[2]["last_op"], "d")

    # 10. Tombstones excluded from catalog state and not flagged invalid
    def test_10_cdc_tombstones_not_invalid_and_not_products(self) -> None:
        cdc_bronze = prepare_bronze_products_cdc_df(self._raw_df([self._cdc_row(None, 99, None, lsn=50)]))
        updates, q, m = build_silver_products_updates(cdc_bronze)
        self.assertEqual(m["tombstones_skipped_from_state"], 1)
        self.assertEqual(m["quarantined_cdc_rows"], 0)
        self.assertEqual(updates.count(), 0)
        self.assertEqual(q.count(), 0)

    # 11. Idempotence of Silver Delta MERGE
    def test_11_idempotent_delta_merge(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = str(Path(td) / "silver_ev")
            bronze = prepare_bronze_events_df(self._raw_df([("s", self._ev_json(), "ecommerce.raw.events", 0, 0)]))
            silver, _q, _m = clean_bronze_events(bronze, SilverConfig(), TEST_SECRET)
            write_silver_events_idempotent(self.spark, silver, p)
            write_silver_events_idempotent(self.spark, silver, p)
            self.assertEqual(self.spark.read.format("delta").load(p).count(), 1)

    # 12. Inactivity window sessionization splits after timeout
    def test_12_sessionization_splits_on_inactivity(self) -> None:
        bronze = prepare_bronze_events_df(
            self._raw_df(
                [
                    ("s1", self._ev_json(ts="2019-10-01 10:00:00 UTC", et="view", pid=1, uid=1, sess="s1"), "ecommerce.raw.events", 0, 0),
                    ("s1", self._ev_json(ts="2019-10-01 10:05:00 UTC", et="cart", pid=1, uid=1, sess="s1"), "ecommerce.raw.events", 0, 1),
                    # 45 minutes later (> 1800s) => new session!
                    ("s1", self._ev_json(ts="2019-10-01 10:50:00 UTC", et="view", pid=2, uid=1, sess="s1"), "ecommerce.raw.events", 0, 2),
                ]
            )
        )
        silver, _q, _m = clean_bronze_events(bronze, SilverConfig(), TEST_SECRET)
        sessions, sm = build_silver_sessions(silver, inactivity_timeout_seconds=1800)
        self.assertEqual(sm["silver_sessions_rows"], 2)
        rows = sessions.orderBy("session_start_time").collect()
        self.assertEqual(rows[0]["event_count"], 2)
        self.assertEqual(rows[0]["cart_count"], 1)
        self.assertEqual(rows[1]["event_count"], 1)

    # 13. Multi-user raw sessions detected & never merged
    def test_13_multi_user_sessions_never_merged(self) -> None:
        bronze = prepare_bronze_events_df(
            self._raw_df(
                [
                    ("shared", self._ev_json(ts="2019-10-01 10:00:00 UTC", uid=11, sess="shared"), "ecommerce.raw.events", 0, 0),
                    ("shared", self._ev_json(ts="2019-10-01 10:01:00 UTC", uid=22, sess="shared"), "ecommerce.raw.events", 0, 1),
                ]
            )
        )
        silver, _q, _m = clean_bronze_events(bronze, SilverConfig(), TEST_SECRET)
        sessions, sm = build_silver_sessions(silver, inactivity_timeout_seconds=1800)
        self.assertEqual(sm["multi_user_raw_sessions_detected"], 1)
        self.assertEqual(sessions.count(), 2)
        self.assertTrue(all(r["session_quality_status"] == "MULTI_USER_SPLIT" for r in sessions.collect()))

    # 14. Great Expectations reports pass on valid Silver data
    def test_14_great_expectations_suites_pass(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = SilverConfig(lakehouse_root=Path(td))
            bronze = prepare_bronze_events_df(self._raw_df([("s", self._ev_json(price=99.0), "ecommerce.raw.events", 0, 0)]))
            silver_ev, _q, _m = clean_bronze_events(bronze, cfg, TEST_SECRET)
            silver_sess, _sm = build_silver_sessions(silver_ev, 1800)
            cdc = prepare_bronze_products_cdc_df(self._raw_df([self._cdc_row("c", 1, {"product_id": 1, "brand": "a", "price": 50.0, "currency": "EUR"}, lsn=1)]))
            prod_upd, _pq, _pm = build_silver_products_updates(cdc)
            merge_silver_products(self.spark, prod_upd, str(cfg.silver_products_path))
            silver_prod = self.spark.read.format("delta").load(str(cfg.silver_products_path))

            r_ev = validate_silver_events(silver_ev, cfg)
            r_pr = validate_silver_products(silver_prod, cfg)
            r_ss = validate_silver_sessions(silver_sess, cfg)
            self.assertTrue(r_ev["success"], r_ev["rules_failed"])
            self.assertTrue(r_pr["success"], r_pr["rules_failed"])
            self.assertTrue(r_ss["success"], r_ss["rules_failed"])
            self.assertTrue(Path(r_ev["html_report_path"]).is_file())

    # 15. Delta paths centralized under lakehouse_root
    def test_15_silver_delta_paths_centralized(self) -> None:
        cfg = SilverConfig(lakehouse_root=Path("/opt/lakehouse"))
        self.assertEqual(str(cfg.silver_events_path).replace("\\", "/"), "/opt/lakehouse/silver/events")
        self.assertEqual(str(cfg.silver_products_path).replace("\\", "/"), "/opt/lakehouse/silver/products")
        self.assertEqual(str(cfg.silver_sessions_path).replace("\\", "/"), "/opt/lakehouse/silver/sessions")

    # 16. Silver checkpoints strictly isolated from B3 and B4
    def test_16_silver_checkpoints_independent(self) -> None:
        cfg = SilverConfig(lakehouse_root=Path("/opt/lakehouse"))
        ckpts = {
            str(cfg.checkpoint_events_dir).replace("\\", "/"),
            str(cfg.checkpoint_products_dir).replace("\\", "/"),
            str(cfg.checkpoint_sessions_dir).replace("\\", "/"),
        }
        self.assertEqual(len(ckpts), 3)
        for c in ckpts:
            self.assertNotIn("checkpoints/spark", c)
            self.assertNotIn("bronze_", c)


if __name__ == "__main__":
    unittest.main()
