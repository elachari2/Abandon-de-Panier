"""Real Spark Structured Streaming + Kafka integration tests (Ticket B3).

Designed to run inside the official Linux `apache/spark:3.5.3-python3` container
(`docker-compose.spark.yml`) connected to `kafka:9092` for real POSIX checkpoints.
Does NOT delete or alter pre-existing Kafka topics or production checkpoints.
"""

from __future__ import annotations

import json
import os
import tempfile
import unittest
import uuid
from pathlib import Path

from streaming.spark.config import SparkStreamingConfig
from streaming.spark.runner import SparkStreamingRunner


def _manage_temp_topic(spark: object, bootstrap_servers: str, topic: str, create: bool) -> None:
    """Create or delete an isolated temporary topic using the JVM Kafka AdminClient."""
    jvm = spark._jvm  # type: ignore[attr-defined]
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", bootstrap_servers)
    admin = jvm.org.apache.kafka.clients.admin.AdminClient.create(props)
    try:
        if create:
            new_topic = jvm.org.apache.kafka.clients.admin.NewTopic(topic, 1, 1)
            topics = jvm.java.util.Collections.singletonList(new_topic)
            admin.createTopics(topics).all().get()
        else:
            topics = jvm.java.util.Collections.singletonList(topic)
            admin.deleteTopics(topics).all().get()
    finally:
        admin.close()


class TestSparkStreamingKafkaIntegration(unittest.TestCase):
    """End-to-end verification on real Kafka topics with persistent checkpoints."""

    def _base_config(self, ckpt_dir: Path, **overrides: object) -> SparkStreamingConfig:
        bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        return SparkStreamingConfig(
            spark_master="local[2]",
            app_name=f"b3-it-{uuid.uuid4().hex[:6]}",
            bootstrap_servers=bootstrap,
            checkpoint_base_dir=ckpt_dir,
            shuffle_partitions=2,
            log_level="ERROR",
            **overrides,
        )

    def test_01_read_real_raw_and_cdc_streams_and_checkpoint_restart(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ckpt_root = Path(td) / "ckpt"
            cfg = self._base_config(ckpt_root, max_offsets_per_trigger=5000)

            # First run: consumes real messages already present in both topics
            runner1 = SparkStreamingRunner(cfg)
            summary1 = runner1.run(stream="both", available_now=True)

            raw_s1 = summary1["stats"]["raw_events"]
            cdc_s1 = summary1["stats"]["products_cdc"]

            self.assertGreaterEqual(raw_s1["total"], 605)
            self.assertEqual(raw_s1["valid"], raw_s1["total"])
            self.assertEqual(raw_s1["invalid"], 0)

            self.assertGreaterEqual(cdc_s1["total"], 8)
            self.assertGreaterEqual(cdc_s1["op_c"], 2)
            self.assertGreaterEqual(cdc_s1["op_u"], 2)
            self.assertGreaterEqual(cdc_s1["op_d"], 2)
            self.assertGreaterEqual(cdc_s1["tombstone"], 2)
            self.assertEqual(cdc_s1["invalid"], 0)

            # Verify distinct checkpoint directories persisted metadata
            self.assertTrue((ckpt_root / "raw_events" / "offsets").is_dir())
            self.assertTrue((ckpt_root / "products_cdc" / "offsets").is_dir())

            # Second run (restart with same checkpoint): 0 duplicate messages reprocessed!
            runner2 = SparkStreamingRunner(cfg)
            summary2 = runner2.run(stream="both", available_now=True)

            self.assertEqual(summary2["stats"]["raw_events"]["total"], 0)
            self.assertEqual(summary2["stats"]["products_cdc"]["total"], 0)

    def test_02_invalid_message_isolated_without_stopping_stream(self) -> None:
        """Publish 1 valid + 1 malformed JSON into an isolated test topic and verify split."""
        from pyspark.sql import SparkSession

        from streaming.spark.spark_session import build_spark_session

        run_tag = uuid.uuid4().hex[:8]
        test_topic = f"b3.it.invalid.{run_tag}"
        with tempfile.TemporaryDirectory() as td:
            ckpt_root = Path(td) / "ckpt"
            cfg = self._base_config(
                ckpt_root,
                raw_topic=test_topic,
                max_offsets_per_trigger=100,
                publish_dlq_to_kafka=False,
            )
            spark: SparkSession = build_spark_session(cfg, with_kafka=True)
            _manage_temp_topic(spark, cfg.bootstrap_servers, test_topic, create=True)
            try:
                good = json.dumps(
                    {
                        "event_time": "2019-10-01 00:00:00 UTC",
                        "event_type": "view",
                        "product_id": 1004856,
                        "category_id": 2053013555631882655,
                        "category_code": "electronics.smartphone",
                        "brand": "samsung",
                        "price": 130.76,
                        "user_id": 541312140,
                        "user_session": f"b3-it-ok-{run_tag}",
                    }
                )
                bad = "{invalid-json-for-b3-test"
                seed_df = spark.createDataFrame(
                    [(f"b3-it-ok-{run_tag}", good), (f"b3-it-bad-{run_tag}", bad)],
                    ["key", "value"],
                )
                (
                    seed_df.write.format("kafka")
                    .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
                    .option("topic", test_topic)
                    .save()
                )

                runner = SparkStreamingRunner(cfg, spark=spark)
                summary = runner.run(stream="events", available_now=True)

                s = summary["stats"]["raw_events"]
                self.assertEqual(s["total"], 2)
                self.assertEqual(s["valid"], 1)
                self.assertEqual(s["invalid"], 1)
            finally:
                try:
                    _manage_temp_topic(spark, cfg.bootstrap_servers, test_topic, create=False)
                finally:
                    spark.stop()

    def test_03_real_dlq_publication_to_ecommerce_dlq_events(self) -> None:
        """Publish an invalid message via an isolated source topic into real ecommerce.dlq.events."""
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F

        from streaming.spark.spark_session import build_spark_session

        run_tag = uuid.uuid4().hex[:8]
        src_topic = f"b31.it.dlqsrc.{run_tag}"
        bad_payload = f"{{invalid-dlq-test-{run_tag}"
        bad_key = f"b31-dlq-bad-{run_tag}"

        with tempfile.TemporaryDirectory() as td:
            ckpt_root = Path(td) / "ckpt"
            cfg = self._base_config(
                ckpt_root,
                raw_topic=src_topic,
                dlq_topic="ecommerce.dlq.events",
                max_offsets_per_trigger=100,
                publish_dlq_to_kafka=True,
            )
            spark: SparkSession = build_spark_session(cfg, with_kafka=True)
            _manage_temp_topic(spark, cfg.bootstrap_servers, src_topic, create=True)
            try:
                # 1. Record initial DLQ count without modifying existing messages
                dlq_before_df = (
                    spark.read.format("kafka")
                    .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
                    .option("subscribe", "ecommerce.dlq.events")
                    .option("startingOffsets", "earliest")
                    .option("endingOffsets", "latest")
                    .load()
                )
                initial_dlq_count = dlq_before_df.count()

                # 2. Seed 1 valid + 1 malformed JSON into isolated source topic
                good_payload = json.dumps(
                    {
                        "event_time": "2019-10-01 00:00:00 UTC",
                        "event_type": "view",
                        "product_id": 1004856,
                        "category_id": 2053013555631882655,
                        "category_code": "electronics.smartphone",
                        "brand": "samsung",
                        "price": 130.76,
                        "user_id": 541312140,
                        "user_session": f"b31-dlq-ok-{run_tag}",
                    }
                )
                seed_df = spark.createDataFrame(
                    [(f"b31-dlq-ok-{run_tag}", good_payload), (bad_key, bad_payload)],
                    ["key", "value"],
                )
                (
                    seed_df.write.format("kafka")
                    .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
                    .option("topic", src_topic)
                    .save()
                )

                # 3. Run Spark streaming with publish_dlq_to_kafka=True
                runner = SparkStreamingRunner(cfg, spark=spark)
                summary = runner.run(stream="events", available_now=True)
                self.assertEqual(summary["stats"]["raw_events"]["total"], 2)
                self.assertEqual(summary["stats"]["raw_events"]["valid"], 1)
                self.assertEqual(summary["stats"]["raw_events"]["invalid"], 1)

                # 4. Read back from ecommerce.dlq.events and verify all required fields
                dlq_after_df = (
                    spark.read.format("kafka")
                    .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
                    .option("subscribe", "ecommerce.dlq.events")
                    .option("startingOffsets", "earliest")
                    .option("endingOffsets", "latest")
                    .load()
                )
                dlq_rows = (
                    dlq_after_df.select(
                        F.col("key").cast("string").alias("key"),
                        F.col("value").cast("string").alias("value"),
                        F.col("offset").alias("dlq_offset"),
                    )
                    .orderBy("dlq_offset")
                    .collect()
                )
                self.assertEqual(
                    len(dlq_rows),
                    initial_dlq_count + 1,
                    f"Expected DLQ count to increase from {initial_dlq_count} by 1",
                )

                new_row = dlq_rows[-1]
                self.assertEqual(new_row["key"], bad_key)
                dlq_doc = json.loads(new_row["value"])
                self.assertEqual(dlq_doc["raw_message"], bad_payload)
                self.assertEqual(dlq_doc["source_topic"], src_topic)
                self.assertEqual(dlq_doc["source_partition"], 0)
                self.assertIsInstance(dlq_doc["source_offset"], int)
                self.assertEqual(dlq_doc["error_reason"], "deserialization_error")
                self.assertEqual(dlq_doc["error_type"], "rees46_validation_error")
                self.assertIn("detected_at_utc", dlq_doc)
                print(
                    f"[B3.1 DLQ PROOF] initial={initial_dlq_count} after={len(dlq_rows)} "
                    f"dlq_offset={new_row['dlq_offset']} payload={new_row['value']}"
                )
            finally:
                try:
                    _manage_temp_topic(spark, cfg.bootstrap_servers, src_topic, create=False)
                finally:
                    spark.stop()

    def test_04_real_processing_time_microbatches(self) -> None:
        """Verify trigger(processingTime='2 seconds') stays active across 2 distinct micro-batches."""
        import threading
        import time

        from pyspark.sql import SparkSession

        from streaming.spark.spark_session import build_spark_session

        run_tag = uuid.uuid4().hex[:8]
        pt_topic = f"b31.it.pt.{run_tag}"

        def _make_event(session_id: str, product_id: int) -> str:
            return json.dumps(
                {
                    "event_time": "2019-10-01 00:00:10 UTC",
                    "event_type": "cart",
                    "product_id": product_id,
                    "category_id": 2053013555631882655,
                    "category_code": "electronics.smartphone",
                    "brand": "samsung",
                    "price": 199.99,
                    "user_id": 541312140,
                    "user_session": session_id,
                }
            )

        with tempfile.TemporaryDirectory() as td:
            ckpt_root = Path(td) / "ckpt"
            cfg = self._base_config(
                ckpt_root,
                raw_topic=pt_topic,
                trigger_interval="2 seconds",
                max_offsets_per_trigger=100,
                publish_dlq_to_kafka=False,
            )
            spark: SparkSession = build_spark_session(cfg, with_kafka=True)
            _manage_temp_topic(spark, cfg.bootstrap_servers, pt_topic, create=True)
            runner = SparkStreamingRunner(cfg, spark=spark)
            errors: list[BaseException] = []

            def _run_stream() -> None:
                try:
                    runner.run(stream="events", available_now=False)
                except BaseException as exc:  # pragma: no cover - surfaced in assertion
                    errors.append(exc)

            thread = threading.Thread(target=_run_stream, daemon=True)
            try:
                thread.start()

                # Wait until query is active
                deadline = time.time() + 15.0
                while (not runner.queries or not runner.queries[0].isActive) and time.time() < deadline:
                    time.sleep(0.2)
                self.assertTrue(runner.queries and runner.queries[0].isActive, "Stream did not start")

                # Publish message #1 and wait for first micro-batch
                df1 = spark.createDataFrame([(f"b31-pt-1-{run_tag}", _make_event(f"b31-pt-1-{run_tag}", 1001))], ["key", "value"])
                df1.write.format("kafka").option("kafka.bootstrap.servers", cfg.bootstrap_servers).option("topic", pt_topic).save()

                deadline = time.time() + 20.0
                while runner.stats["raw_events"]["total"] < 1 and time.time() < deadline:
                    time.sleep(0.3)

                self.assertEqual(runner.stats["raw_events"]["total"], 1)
                self.assertEqual(runner.stats["raw_events"]["valid"], 1)
                batches_after_first = runner.stats["raw_events"]["batches"]
                self.assertGreaterEqual(batches_after_first, 1)
                # Confirm stream stayed active between publications
                self.assertTrue(runner.queries[0].isActive, "Stream stopped unexpectedly after batch 1")

                # Publish message #2 while stream is active and wait for subsequent micro-batch
                df2 = spark.createDataFrame([(f"b31-pt-2-{run_tag}", _make_event(f"b31-pt-2-{run_tag}", 1002))], ["key", "value"])
                df2.write.format("kafka").option("kafka.bootstrap.servers", cfg.bootstrap_servers).option("topic", pt_topic).save()

                deadline = time.time() + 20.0
                while runner.stats["raw_events"]["total"] < 2 and time.time() < deadline:
                    time.sleep(0.3)

                self.assertEqual(runner.stats["raw_events"]["total"], 2)
                self.assertEqual(runner.stats["raw_events"]["valid"], 2)
                self.assertGreater(
                    runner.stats["raw_events"]["batches"],
                    batches_after_first,
                    "Message #2 was not processed in a subsequent micro-batch",
                )

                # Clean graceful shutdown
                runner.request_stop()
                thread.join(timeout=15.0)
                self.assertFalse(thread.is_alive(), "Streaming thread did not terminate cleanly")
                self.assertFalse(runner.queries[0].isActive)
                self.assertEqual(errors, [])

                offsets_dir = ckpt_root / "raw_events" / "offsets"
                offset_files = sorted(p.name for p in offsets_dir.iterdir() if p.name.isdigit())
                self.assertGreaterEqual(len(offset_files), 2, f"Expected >=2 offset files, got {offset_files}")
                last_offset_text = (offsets_dir / offset_files[-1]).read_text(encoding="utf-8")
                self.assertIn(f'"{pt_topic}":{{"0":2}}', last_offset_text)
                print(
                    f"[B3.1 PROCESSING_TIME PROOF] batches={runner.stats['raw_events']['batches']} "
                    f"total={runner.stats['raw_events']['total']} offset_files={offset_files} "
                    f"final_offset={last_offset_text.splitlines()[-1]}"
                )
            finally:
                runner.request_stop()
                thread.join(timeout=10.0)
                try:
                    _manage_temp_topic(spark, cfg.bootstrap_servers, pt_topic, create=False)
                finally:
                    spark.stop()


if __name__ == "__main__":
    unittest.main()
