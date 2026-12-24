"""Unit tests for REES46 chunked Kafka producer (Ticket B1)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from analytics.src.dataset_config import EXPECTED_REES46_COLUMNS
from ingestion.producers.rees46_producer import (
    ProducerSettings,
    REES46KafkaProducer,
    validate_and_serialize_event,
)


class TestB1Producer(unittest.TestCase):
    """Validate event validation, DLQ routing, chunked reading, and counters."""

    def test_valid_event_serialization_and_partition_key(self) -> None:
        row = {
            "event_time": "2019-10-01 00:00:00 UTC",
            "event_type": "cart",
            "product_id": 1004856,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "samsung",
            "price": 130.76,
            "user_id": 541312140,
            "user_session": "72d76fde-8bb3-4e00-8c23-a032dfed738c",
        }
        is_valid, key, payload, err = validate_and_serialize_event(row)
        self.assertTrue(is_valid)
        self.assertIsNone(err)
        self.assertEqual(key, "72d76fde-8bb3-4e00-8c23-a032dfed738c")
        data = json.loads(payload)
        self.assertEqual(data["schema_version"], "1.0")
        self.assertEqual(data["event_type"], "cart")
        self.assertEqual(data["product_id"], 1004856)

    def test_remove_from_cart_rejected_to_dlq(self) -> None:
        row = {
            "event_time": "2019-10-01 00:00:00 UTC",
            "event_type": "remove_from_cart",
            "product_id": 100,
            "category_id": 10,
            "category_code": None,
            "brand": None,
            "price": 10.0,
            "user_id": 1,
            "user_session": "s1",
        }
        is_valid, _key, payload, err = validate_and_serialize_event(row)
        self.assertFalse(is_valid)
        self.assertIn("invalid_event_type:remove_from_cart", str(err))
        dlq = json.loads(payload)
        self.assertIn("error_reasons", dlq)

    def test_negative_price_and_missing_session_routed_to_dlq(self) -> None:
        row = {
            "event_time": "2019-10-01 00:00:00 UTC",
            "event_type": "view",
            "product_id": 100,
            "category_id": 10,
            "category_code": None,
            "brand": None,
            "price": -5.0,
            "user_id": 1,
            "user_session": None,
        }
        is_valid, key, _payload, err = validate_and_serialize_event(row)
        self.assertFalse(is_valid)
        self.assertEqual(key, "1")  # fallback to user_id
        self.assertIn("invalid_price", str(err))
        self.assertIn("missing_user_session", str(err))

    def test_dry_run_chunked_limit_and_counters(self) -> None:
        lines = [
            "2019-10-01 00:00:00 UTC,view,100,10,a.b,brandA,10.5,1,s1",
            "2019-10-01 00:00:01 UTC,cart,100,10,a.b,brandA,10.5,1,s1",
            "2019-10-01 00:00:02 UTC,purchase,100,10,a.b,brandA,-1.0,1,s1",
            "2019-10-01 00:00:03 UTC,view,101,10,a.b,brandA,20.0,2,s2",
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "mini.csv"
            csv_path.write_text(
                ",".join(EXPECTED_REES46_COLUMNS) + "\n" + "\n".join(lines) + "\n",
                encoding="utf-8",
            )
            settings = ProducerSettings(
                bootstrap_servers="localhost:19092",
                raw_topic="ecommerce.raw.events",
                dlq_topic="ecommerce.dlq.events",
                chunk_size=2,
            )
            runner = REES46KafkaProducer(settings=settings, dry_run=True)
            metrics = runner.run(csv_path=csv_path, limit=3)
            self.assertEqual(metrics["read_count"], 3)
            self.assertEqual(metrics["published_count"], 2)
            self.assertEqual(metrics["dlq_count"], 1)
            self.assertEqual(metrics["failed_count"], 0)


if __name__ == "__main__":
    unittest.main()
