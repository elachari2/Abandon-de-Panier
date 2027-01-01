"""Pure unit tests (mocked, no Kafka broker required) for streaming/producer (Ticket B1)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from analytics.src.dataset_config import EXPECTED_REES46_COLUMNS
from streaming.producer.config import ProducerConfig
from streaming.producer.kafka_client import KafkaConnectionError
from streaming.producer.runner import REES46StreamProducer
from streaming.producer.serializer import REES46_FIELDS, serialize_rees46_row


class _FakeKafkaClient:
    """In-memory fake Kafka client simulating delivery success, errors, or outages."""

    def __init__(self, fail_connect: bool = False, fail_indices: set[int] | None = None) -> None:
        self.fail_connect = fail_connect
        self.fail_indices = fail_indices or set()
        self.published: list[tuple[str | None, str]] = []
        self._call_count = 0
        self.flushed = False

    def connect(self, timeout_sec: float = 5.0) -> list[str]:
        if self.fail_connect:
            raise KafkaConnectionError("Simulated broker outage")
        return ["ecommerce.raw.events"]

    def publish(self, key: str | None, payload: str, on_result: Any) -> None:
        self._call_count += 1
        if self._call_count in self.fail_indices:
            on_result(False, "Simulated delivery failure")
        else:
            self.published.append((key, payload))
            on_result(True, None)

    def flush(self, timeout_sec: float = 30.0) -> int:
        self.flushed = True
        return 0


def _write_csv(tmp_path: Path, lines: list[str], name: str = "sample.csv") -> Path:
    csv_path = tmp_path / name
    csv_path.write_text(",".join(EXPECTED_REES46_COLUMNS) + "\n" + "\n".join(lines) + "\n", encoding="utf-8")
    return csv_path


class TestStreamingProducerUnit(unittest.TestCase):
    """Covers all 10 unit test scenarios required by Ticket B1."""

    def _sample_row(self, **overrides: Any) -> dict[str, Any]:
        base: dict[str, Any] = {
            "event_time": "2019-10-01 00:00:00 UTC",
            "event_type": "view",
            "product_id": 44600062,
            "category_id": 2103807459595387724,
            "category_code": "electronics.smartphone",
            "brand": "shiseido",
            "price": 35.79,
            "user_id": 541312140,
            "user_session": "72d76fde-8bb3-4e00-8c23-a032dfed738c",
        }
        base.update(overrides)
        return base

    # 1. Reading a test CSV by chunks
    def test_01_chunked_csv_reading_sample_mode(self) -> None:
        rows = [
            f"2019-10-01 00:00:0{i} UTC,view,{100+i},10,a.b,brandA,12.5,1,sess-1"
            for i in range(5)
        ]
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            csv_path = _write_csv(tmp, rows)
            fake = _FakeKafkaClient()
            cfg = ProducerConfig(chunk_size=2, reject_file=tmp / "rejects.jsonl")
            metrics = REES46StreamProducer(cfg, kafka_client=fake).run(
                csv_path=csv_path, mode="sample", max_chunks=2
            )
            self.assertEqual(metrics.chunks_processed, 2)
            self.assertEqual(metrics.rows_read, 4)
            self.assertEqual(metrics.published_messages, 4)
            self.assertTrue(fake.flushed)

    # 2. Row conversion to valid JSON with exact 9 REES46 fields
    def test_02_row_converted_to_exact_rees46_json(self) -> None:
        ev = serialize_rees46_row(self._sample_row(event_type="cart"))
        self.assertTrue(ev.is_valid)
        self.assertIsNotNone(ev.payload)
        doc = json.loads(ev.payload or "{}")
        self.assertEqual(tuple(doc.keys()), REES46_FIELDS)
        self.assertEqual(doc["event_type"], "cart")
        self.assertEqual(doc["product_id"], 44600062)
        self.assertIsInstance(doc["price"], float)

    # 3. Missing optional fields stay None (never invented)
    def test_03_missing_optional_fields_remain_null(self) -> None:
        ev = serialize_rees46_row(
            self._sample_row(category_id=None, category_code="", brand=float("nan"))
        )
        self.assertTrue(ev.is_valid)
        doc = json.loads(ev.payload or "{}")
        self.assertIsNone(doc["category_id"])
        self.assertIsNone(doc["category_code"])
        self.assertIsNone(doc["brand"])

    # 4. Timestamp validation and preservation
    def test_04_timestamp_validation_and_preservation(self) -> None:
        ok_ev = serialize_rees46_row(self._sample_row(event_time="2019-10-01 12:34:56 UTC"))
        self.assertTrue(ok_ev.is_valid)
        self.assertEqual(json.loads(ok_ev.payload or "{}")["event_time"], "2019-10-01 12:34:56 UTC")

        bad_ev = serialize_rees46_row(self._sample_row(event_time="not-a-timestamp"))
        self.assertFalse(bad_ev.is_valid)
        self.assertIn("invalid_event_time", bad_ev.errors)

    # 5. Numeric value conversion & validation
    def test_05_numeric_conversion_and_validation(self) -> None:
        bad_price = serialize_rees46_row(self._sample_row(price=-1.0))
        self.assertFalse(bad_price.is_valid)
        self.assertIn("invalid_price", bad_price.errors)

        nan_price = serialize_rees46_row(self._sample_row(price=float("nan")))
        self.assertFalse(nan_price.is_valid)
        self.assertIn("missing_price", nan_price.errors)

        bad_pid = serialize_rees46_row(self._sample_row(product_id=0))
        self.assertFalse(bad_pid.is_valid)
        self.assertIn("non_positive_product_id", bad_pid.errors)

        ok_zero_price = serialize_rees46_row(self._sample_row(price=0))
        self.assertTrue(ok_zero_price.is_valid)
        self.assertEqual(json.loads(ok_zero_price.payload or "{}")["price"], 0.0)

    # 6. Partition key generation from user_session (explicit None when missing)
    def test_06_partition_key_uses_user_session(self) -> None:
        e1 = serialize_rees46_row(self._sample_row(user_session="sess-abc"))
        e2 = serialize_rees46_row(self._sample_row(user_session="sess-abc", event_type="purchase"))
        self.assertEqual(e1.key, "sess-abc")
        self.assertEqual(e1.key, e2.key)

        missing = serialize_rees46_row(self._sample_row(user_session=None))
        self.assertTrue(missing.is_valid)
        self.assertIsNone(missing.key)

    # 7. Reject invalid lines (including simulated remove_from_cart) and isolate to JSONL
    def test_07_invalid_rows_and_remove_from_cart_isolated_to_reject_file(self) -> None:
        lines = [
            "2019-10-01 00:00:00 UTC,view,100,10,a.b,brandA,10.5,1,sess-1",
            "2019-10-01 00:00:01 UTC,remove_from_cart,100,10,a.b,brandA,10.5,1,sess-1",
            "2019-10-01 00:00:02 UTC,cart,101,10,a.b,brandA,-5.0,1,sess-1",
        ]
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            csv_path = _write_csv(tmp, lines)
            reject_file = tmp / "rejects.jsonl"
            fake = _FakeKafkaClient()
            cfg = ProducerConfig(chunk_size=10, reject_file=reject_file)
            metrics = REES46StreamProducer(cfg, kafka_client=fake).run(
                csv_path=csv_path, mode="test", limit=10
            )
            self.assertEqual(metrics.rows_read, 3)
            self.assertEqual(metrics.published_messages, 1)
            self.assertEqual(metrics.rejected_messages, 2)
            rejects = [json.loads(line) for line in reject_file.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(len(rejects), 2)
            self.assertIn("invalid_event_type:remove_from_cart", rejects[0]["errors"])
            self.assertIn("invalid_price", rejects[1]["errors"])

    # 8. Delivery failures counted as kafka_errors (never as published)
    def test_08_delivery_error_handling(self) -> None:
        lines = [
            "2019-10-01 00:00:00 UTC,view,100,10,a.b,brandA,10.5,1,sess-1",
            "2019-10-01 00:00:01 UTC,cart,101,10,a.b,brandA,20.0,1,sess-1",
            "2019-10-01 00:00:02 UTC,purchase,102,10,a.b,brandA,30.0,1,sess-1",
        ]
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            csv_path = _write_csv(tmp, lines)
            fake = _FakeKafkaClient(fail_indices={2})
            cfg = ProducerConfig(chunk_size=10, reject_file=tmp / "rejects.jsonl")
            metrics = REES46StreamProducer(cfg, kafka_client=fake).run(
                csv_path=csv_path, mode="test", limit=10
            )
            self.assertEqual(metrics.valid_messages, 3)
            self.assertEqual(metrics.published_messages, 2)
            self.assertEqual(metrics.kafka_errors, 1)
            self.assertTrue(metrics.counters_coherent)

    # 9. Unavailable Kafka raises KafkaConnectionError explicitly
    def test_09_unavailable_kafka_raises_explicit_error(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            csv_path = _write_csv(tmp, ["2019-10-01 00:00:00 UTC,view,100,10,a.b,brandA,10.5,1,sess-1"])
            fake = _FakeKafkaClient(fail_connect=True)
            cfg = ProducerConfig(chunk_size=10, reject_file=tmp / "rejects.jsonl")
            with self.assertRaises(KafkaConnectionError):
                REES46StreamProducer(cfg, kafka_client=fake).run(csv_path=csv_path, mode="test", limit=1)

    # 10. Coherent counters & missing session key tracking
    def test_10_metrics_coherence_and_missing_session_counter(self) -> None:
        lines = [
            "2019-10-01 00:00:00 UTC,view,100,10,,brandA,10.5,1,",
            "2019-10-01 00:00:01 UTC,cart,101,10,a.b,,20.0,1,sess-2",
            "bad-ts,view,102,10,a.b,brandA,5.0,1,sess-3",
        ]
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            csv_path = _write_csv(tmp, lines)
            fake = _FakeKafkaClient()
            cfg = ProducerConfig(chunk_size=10, reject_file=tmp / "rejects.jsonl")
            metrics = REES46StreamProducer(cfg, kafka_client=fake).run(
                csv_path=csv_path, mode="full"
            )
            data = metrics.to_dict()
            self.assertEqual(data["rows_read"], 3)
            self.assertEqual(data["valid_messages"], 2)
            self.assertEqual(data["published_messages"], 2)
            self.assertEqual(data["rejected_messages"], 1)
            self.assertEqual(data["kafka_errors"], 0)
            self.assertEqual(data["missing_session_keys"], 1)
            self.assertTrue(data["counters_coherent"])
            self.assertGreaterEqual(data["throughput_msg_per_sec"], 0.0)


if __name__ == "__main__":
    unittest.main()
