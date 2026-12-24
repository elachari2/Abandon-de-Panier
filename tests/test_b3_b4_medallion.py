"""Unit and integration tests for Medallion Bronze/Silver/Gold (Tickets B3 & B4)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from lakehouse.medallion_runner import build_cdc_catalog_snapshot, run_medallion_batch


class TestB3B4Medallion(unittest.TestCase):
    """Verify Bronze traceability, Silver pseudonymization/CDC join/DLQ, and Gold KPIs."""

    def test_cdc_catalog_snapshot_handles_create_update_delete(self) -> None:
        cdc_records = [
            {"value": json.dumps({"payload": {"op": "c", "after": {"product_id": 10, "brand": "b1", "price": 100.0}}})},
            {"value": json.dumps({"payload": {"op": "u", "after": {"product_id": 10, "brand": "b1", "price": 120.0}}})},
            {"value": json.dumps({"payload": {"op": "c", "after": {"product_id": 20, "brand": "b2", "price": 50.0}}})},
            {"value": json.dumps({"payload": {"op": "d", "before": {"product_id": 20}}})},
            {"value": None},  # tombstone
        ]
        snap = build_cdc_catalog_snapshot(cdc_records)
        self.assertEqual(len(snap), 1)
        self.assertEqual(int(snap.loc[0, "product_id"]), 10)
        self.assertAlmostEqual(float(snap.loc[0, "cdc_price"]), 120.0)

    def test_medallion_bronze_silver_gold_and_restart_dedup(self) -> None:
        raw_records = [
            {
                "topic": "ecommerce.raw.events",
                "partition": 0,
                "offset": 0,
                "key": "s1",
                "value": json.dumps(
                    {
                        "event_time": "2019-10-01 10:00:00 UTC",
                        "event_type": "cart",
                        "product_id": 10,
                        "price": 99.0,
                        "user_id": 12345,
                        "user_session": "s1",
                    }
                ),
            },
            {
                "topic": "ecommerce.raw.events",
                "partition": 0,
                "offset": 1,
                "key": "s1",
                "value": json.dumps(
                    {
                        "event_time": "2019-10-01 10:02:00 UTC",
                        "event_type": "purchase",
                        "product_id": 10,
                        "price": 99.0,
                        "user_id": 12345,
                        "user_session": "s1",
                    }
                ),
            },
            {
                "topic": "ecommerce.raw.events",
                "partition": 0,
                "offset": 2,
                "key": "s_bad",
                "value": json.dumps(
                    {
                        "event_time": "2019-10-01 10:03:00 UTC",
                        "event_type": "remove_from_cart",
                        "product_id": 10,
                        "price": 10.0,
                        "user_id": 999,
                        "user_session": "s_bad",
                    }
                ),
            },
        ]
        cdc_records = [
            {"value": json.dumps({"payload": {"op": "u", "after": {"product_id": 10, "brand": "samsung", "price": 150.0}}})}
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            base_dir = Path(tmpdir)
            res = run_medallion_batch(raw_records, cdc_records, base_dir, hmac_secret=b"test-secret")
            self.assertEqual(res["bronze_rows"], 3)
            self.assertEqual(res["dlq_rows"], 1)
            self.assertEqual(res["silver_rows"], 2)
            self.assertEqual(res["gold_sessions"], 1)

            silver_df = pd.read_parquet(res["silver_path"])
            self.assertNotIn("user_id", silver_df.columns)
            self.assertIn("user_pseudo_id", silver_df.columns)
            self.assertAlmostEqual(float(silver_df["price"].iloc[0]), 150.0)

            # Re-run same batch (restart simulation) -> no duplicate rows in Bronze or Silver
            res2 = run_medallion_batch(raw_records, cdc_records, base_dir, hmac_secret=b"test-secret")
            self.assertEqual(res2["bronze_rows"], 3)
            self.assertEqual(res2["silver_rows"], 2)


if __name__ == "__main__":
    unittest.main()
