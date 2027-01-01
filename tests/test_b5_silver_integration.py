"""Real integration tests for Silver Lakehouse + Great Expectations (Ticket B5).

Tests A, B, C, D, and E on isolated temp Delta paths (never modifying production
`/opt/lakehouse/bronze/` or B3/B4 checkpoints).
"""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from streaming.lakehouse.bronze_writer import (
    prepare_bronze_events_df,
    prepare_bronze_products_cdc_df,
)
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session
from streaming.lakehouse.silver.config import SilverConfig
from streaming.lakehouse.silver.events_cleaner import clean_bronze_events
from streaming.lakehouse.silver.hmac_pseudonymizer import pseudonymize_value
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
from streaming.lakehouse.silver.silver_runner import SilverLakehouseRunner
from streaming.lakehouse.silver.silver_writer import (
    write_quarantine_idempotent,
    write_silver_events_idempotent,
    write_silver_sessions_idempotent,
)

TEST_SECRET = b"9" * 64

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


class TestB5SilverIntegration(unittest.TestCase):
    """Covers real Delta tests A, B, C, D, and idempotent replay E."""

    def _spark(self, root: Path):
        return build_delta_spark_session(
            DeltaLakeConfig(app_name="b5-it", lakehouse_root=root, shuffle_partitions=2, log_level="ERROR"),
            with_kafka=False,
        )

    def _raw_df(self, spark, rows: list[tuple]):
        now = datetime(2026, 12, 30, 0, 0, 0, tzinfo=timezone.utc)
        return spark.createDataFrame([(k, v, t, int(p), int(o), now) for (k, v, t, p, o) in rows], KAFKA_RAW_SCHEMA)

    def _ev(self, ts: str, et: str, pid: int, price: float, uid: int, sess: str) -> str:
        return json.dumps(
            {
                "event_time": ts,
                "event_type": et,
                "product_id": pid,
                "category_id": 100,
                "category_code": "electronics.smartphone",
                "brand": "Samsung",
                "price": price,
                "user_id": uid,
                "user_session": sess,
            }
        )

    def test_a_b_c_d_e_isolated_delta_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg = SilverConfig(lakehouse_root=root, shuffle_partitions=2, log_level="ERROR")
            spark = self._spark(root)
            try:
                # Seed isolated Bronze tables (events + CDC)
                raw_rows = [
                    ("s1", self._ev("2019-10-01 10:00:00 UTC", "view", 10, 100.0, 111, "s1"), "t", 0, 0),
                    ("s1", self._ev("2019-10-01 10:02:00 UTC", "view", 11, 200.0, 111, "s1"), "t", 0, 1),
                    ("s1", self._ev("2019-10-01 10:03:00 UTC", "cart", 11, 200.0, 111, "s1"), "t", 0, 2),
                    # Exact duplicate
                    ("s1", self._ev("2019-10-01 10:03:00 UTC", "cart", 11, 200.0, 111, "s1"), "t", 0, 3),
                    # After 45 min inactivity => new session!
                    ("s1", self._ev("2019-10-01 10:48:00 UTC", "view", 12, 50.0, 111, "s1"), "t", 0, 4),
                    # Second user on same raw session id => MUST NOT merge
                    ("s1", self._ev("2019-10-01 10:04:00 UTC", "view", 10, 100.0, 222, "s1"), "t", 0, 5),
                    # Invalid zero-price row => quarantine
                    ("s2", self._ev("2019-10-01 11:00:00 UTC", "view", 13, 0.0, 333, "s2"), "t", 0, 6),
                ]
                bronze_ev = prepare_bronze_events_df(self._raw_df(spark, raw_rows))
                bronze_ev.write.format("delta").partitionBy("ingestion_date").save(str(cfg.bronze_events_path))

                def _cdc(op, pid, after, lsn):
                    k = json.dumps({"schema": {"type": "struct"}, "payload": {"product_id": pid}})
                    if op is None:
                        return (k, None, "cdc.public.products", 0, lsn)
                    v = json.dumps(
                        {
                            "schema": {"type": "struct"},
                            "payload": {
                                "before": {"product_id": pid} if op == "d" else None,
                                "after": after,
                                "source": {"version": "3.0.0.Final", "connector": "postgresql", "name": "cdc", "ts_ms": 1000 + lsn, "snapshot": "false", "db": "ecommerce", "schema": "public", "table": "products", "txId": lsn, "lsn": lsn},
                                "op": op,
                                "ts_ms": 1000 + lsn,
                            },
                        }
                    )
                    return (k, v, "cdc.public.products", 0, lsn)

                cdc_rows = [
                    _cdc("c", 10, {"product_id": 10, "brand": "samsung", "price": 100.0, "currency": "EUR", "created_at": "2026-12-30T00:00:00Z", "updated_at": "2026-12-30T00:00:00Z"}, 1),
                    _cdc("u", 10, {"product_id": 10, "brand": "samsung", "price": 120.0, "currency": "EUR", "created_at": "2026-12-30T00:00:00Z", "updated_at": "2026-12-30T00:05:00Z"}, 2),
                    _cdc("c", 20, {"product_id": 20, "brand": "apple", "price": 999.0, "currency": "EUR", "created_at": "2026-12-30T00:00:00Z", "updated_at": "2026-12-30T00:00:00Z"}, 3),
                    _cdc("d", 20, None, 4),
                    _cdc(None, 20, None, 5),  # tombstone
                ]
                bronze_cdc = prepare_bronze_products_cdc_df(self._raw_df(spark, cdc_rows))
                bronze_cdc.write.format("delta").partitionBy("ingestion_date").save(str(cfg.bronze_products_cdc_path))

                # Run 1
                runner = SilverLakehouseRunner(cfg, spark=spark, hmac_secret=TEST_SECRET)
                s1 = runner.run_batch(run_quality=True)

                # Test A: silver_events
                self.assertEqual(s1["events"]["bronze_input_rows"], 7)
                self.assertEqual(s1["events"]["quarantined_rows"], 1)
                self.assertEqual(s1["events"]["duplicates_removed"], 1)
                self.assertEqual(s1["events"]["silver_events_rows"], 5)
                ev_df = spark.read.format("delta").load(str(cfg.silver_events_path))
                self.assertNotIn("user_id", ev_df.columns)
                self.assertNotIn("user_session", ev_df.columns)
                hashes = {r["user_id_hash"] for r in ev_df.collect()}
                self.assertIn(pseudonymize_value(111, TEST_SECRET), hashes)
                self.assertIn(pseudonymize_value(222, TEST_SECRET), hashes)

                # Test B: silver_products
                prod_df = spark.read.format("delta").load(str(cfg.silver_products_path))
                by_id = {r["product_id"]: r for r in prod_df.collect()}
                self.assertEqual(len(by_id), 2)
                self.assertTrue(by_id[10]["is_active"])
                self.assertAlmostEqual(by_id[10]["price"], 120.0)
                self.assertFalse(by_id[20]["is_active"])
                self.assertEqual(by_id[20]["last_op"], "d")
                self.assertEqual(s1["products"]["tombstones_skipped_from_state"], 1)

                # Test C: silver_sessions (user 111 split into 2 sessions + user 222 separate = 3 sessions)
                sess_df = spark.read.format("delta").load(str(cfg.silver_sessions_path))
                self.assertEqual(sess_df.count(), 3)
                self.assertEqual(s1["sessions"]["multi_user_raw_sessions_detected"], 1)

                # Test D: GE passed on valid Silver tables AND catches injected bad rows
                self.assertTrue(s1["quality"]["silver_events"]["success"])
                self.assertTrue(s1["quality"]["silver_products"]["success"])
                self.assertTrue(s1["quality"]["silver_sessions"]["success"])

                bad_ev = ev_df.withColumn("price", F.lit(-1.0))
                bad_report = validate_silver_events(bad_ev, cfg)
                self.assertFalse(bad_report["success"])
                self.assertTrue(any("between" in r for r in bad_report["rules_failed"]))

                # Test E: Replay idempotence -> exact same row counts
                s2 = runner.run_batch(run_quality=True)
                self.assertEqual(spark.read.format("delta").load(str(cfg.silver_events_path)).count(), 5)
                self.assertEqual(spark.read.format("delta").load(str(cfg.silver_products_path)).count(), 2)
                self.assertEqual(spark.read.format("delta").load(str(cfg.silver_sessions_path)).count(), 3)
                self.assertEqual(spark.read.format("delta").load(str(cfg.quarantine_events_path)).count(), 1)
                self.assertEqual(s2["products"]["silver_products_total"], 2)
            finally:
                spark.stop()


if __name__ == "__main__":
    unittest.main()
