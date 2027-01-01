"""Real Kafka integration test for streaming/producer (Ticket B1).

Requires the existing Sprint 1 Kafka broker on `localhost:19092` (does NOT recreate
topics, delete data, or touch PostgreSQL/Debezium). Uses a unique test session tag
so produced messages can be consumed back and verified unambiguously.
"""

from __future__ import annotations

import json
import tempfile
import unittest
import uuid
from pathlib import Path

from confluent_kafka import Consumer

from analytics.src.dataset_config import EXPECTED_REES46_COLUMNS
from streaming.producer.config import ProducerConfig
from streaming.producer.runner import REES46StreamProducer
from streaming.producer.serializer import REES46_FIELDS


class TestStreamingProducerKafkaIntegration(unittest.TestCase):
    """End-to-end test against the real Kafka broker (`ecommerce.raw.events`)."""

    def test_publish_consume_and_session_partitioning(self) -> None:
        config = ProducerConfig.from_env()
        run_tag = uuid.uuid4().hex[:8]
        session_a = f"b1-it-{run_tag}-A"
        session_b = f"b1-it-{run_tag}-B"

        lines = [
            f"2019-10-01 00:00:01 UTC,view,1004856,2053013555631882655,electronics.smartphone,samsung,130.76,541312140,{session_a}",
            f"2019-10-01 00:00:02 UTC,cart,1004856,2053013555631882655,electronics.smartphone,samsung,130.76,541312140,{session_a}",
            f"2019-10-01 00:00:03 UTC,purchase,1004856,2053013555631882655,electronics.smartphone,samsung,130.76,541312140,{session_a}",
            f"2019-10-01 00:00:04 UTC,view,44600062,2103807459595387724,,shiseido,35.79,519107250,{session_b}",
            f"2019-10-01 00:00:05 UTC,cart,44600062,2103807459595387724,,shiseido,35.79,519107250,{session_b}",
        ]

        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            csv_path = tmp / "b1_it.csv"
            csv_path.write_text(
                ",".join(EXPECTED_REES46_COLUMNS) + "\n" + "\n".join(lines) + "\n",
                encoding="utf-8",
            )
            cfg = ProducerConfig(
                bootstrap_servers=config.bootstrap_servers,
                topic=config.topic,
                chunk_size=10,
                reject_file=tmp / "rejects.jsonl",
            )
            metrics = REES46StreamProducer(cfg).run(csv_path=csv_path, mode="test", limit=5)

        self.assertEqual(metrics.rows_read, 5)
        self.assertEqual(metrics.published_messages, 5)
        self.assertEqual(metrics.rejected_messages, 0)
        self.assertEqual(metrics.kafka_errors, 0)
        self.assertTrue(metrics.counters_coherent)

        consumer = Consumer(
            {
                "bootstrap.servers": config.bootstrap_servers,
                "group.id": f"b1-it-verifier-{run_tag}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        matched: list[tuple[str | None, int, dict]] = []
        try:
            consumer.subscribe([config.topic])
            empty_polls = 0
            while len(matched) < 5 and empty_polls < 15:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    empty_polls += 1
                    continue
                if msg.error():
                    continue
                empty_polls = 0
                key = msg.key().decode("utf-8") if msg.key() is not None else None
                if key in {session_a, session_b}:
                    matched.append((key, msg.partition(), json.loads(msg.value().decode("utf-8"))))
        finally:
            consumer.close()

        self.assertEqual(len(matched), 5, f"Expected 5 tagged messages, found {len(matched)}")

        partitions_a = {p for k, p, _ in matched if k == session_a}
        partitions_b = {p for k, p, _ in matched if k == session_b}
        self.assertEqual(len(partitions_a), 1, f"session_a spread across partitions: {partitions_a}")
        self.assertEqual(len(partitions_b), 1, f"session_b spread across partitions: {partitions_b}")

        for key, _part, doc in matched:
            self.assertEqual(tuple(doc.keys()), REES46_FIELDS)
            self.assertEqual(doc["user_session"], key)
            self.assertIn(doc["event_type"], {"view", "cart", "purchase"})


if __name__ == "__main__":
    unittest.main()
