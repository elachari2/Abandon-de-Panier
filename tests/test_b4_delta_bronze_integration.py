"""Real Delta Lake 3.3.1 + Kafka integration tests for Bronze layer (Ticket B4).

Uses isolated temporary Kafka topics (created via JVM AdminClient and deleted in `finally`)
and temporary Delta table locations under `/tmp/` so pre-existing Kafka topics,
B3 checkpoints, and production `/opt/lakehouse` tables are never altered.
"""

from __future__ import annotations

import json
import os
import tempfile
import unittest
import uuid
from pathlib import Path

from streaming.lakehouse.bronze_runner import BronzeLakehouseRunner
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session


def _manage_temp_topic(spark: object, bootstrap_servers: str, topic: str, create: bool) -> None:
    jvm = spark._jvm  # type: ignore[attr-defined]
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", bootstrap_servers)
    admin = jvm.org.apache.kafka.clients.admin.AdminClient.create(props)
    try:
        if create:
            new_topic = jvm.org.apache.kafka.clients.admin.NewTopic(topic, 1, 1)
            admin.createTopics(jvm.java.util.Collections.singletonList(new_topic)).all().get()
        else:
            admin.deleteTopics(jvm.java.util.Collections.singletonList(topic)).all().get()
    finally:
        admin.close()


class TestB4DeltaBronzeIntegration(unittest.TestCase):
    """Tests A, B, and D on real Kafka + real Delta Lake 3.3.1."""

    def _cfg(self, root: Path, raw_topic: str, cdc_topic: str) -> DeltaLakeConfig:
        return DeltaLakeConfig(
            app_name=f"b4-it-{uuid.uuid4().hex[:6]}",
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            raw_topic=raw_topic,
            cdc_topic=cdc_topic,
            lakehouse_root=root,
            shuffle_partitions=2,
            log_level="ERROR",
        )

    def test_a_raw_stream_writes_delta_and_matches_kafka(self) -> None:
        tag = uuid.uuid4().hex[:8]
        raw_topic = f"b4.it.raw.{tag}"
        cdc_topic = f"b4.it.cdc.unused.{tag}"
        with tempfile.TemporaryDirectory() as td:
            cfg = self._cfg(Path(td), raw_topic, cdc_topic)
            spark = build_delta_spark_session(cfg, with_kafka=True)
            _manage_temp_topic(spark, cfg.bootstrap_servers, raw_topic, create=True)
            try:
                ev1 = json.dumps(
                    {
                        "event_time": "2019-10-01 00:01:00 UTC",
                        "event_type": "view",
                        "product_id": 1004856,
                        "category_id": 2053013555631882655,
                        "category_code": "electronics.smartphone",
                        "brand": "samsung",
                        "price": 130.76,
                        "user_id": 541312140,
                        "user_session": f"b4-sess-{tag}",
                    }
                )
                ev2 = json.dumps(
                    {
                        "event_time": "2019-10-01 00:02:00 UTC",
                        "event_type": "cart",
                        "product_id": 1004856,
                        "category_id": 2053013555631882655,
                        "category_code": "electronics.smartphone",
                        "brand": "samsung",
                        "price": 130.76,
                        "user_id": 541312140,
                        "user_session": f"b4-sess-{tag}",
                    }
                )
                bad = f"{{corrupt-b4-{tag}"
                spark.createDataFrame(
                    [(f"b4-sess-{tag}", ev1), (f"b4-sess-{tag}", ev2), (f"b4-bad-{tag}", bad)],
                    ["key", "value"],
                ).coalesce(1).write.format("kafka").option("kafka.bootstrap.servers", cfg.bootstrap_servers).option("topic", raw_topic).save()

                runner = BronzeLakehouseRunner(cfg, spark=spark)
                runner.run(stream="events", available_now=True)

                rows = (
                    spark.read.format("delta")
                    .load(str(cfg.bronze_events_path))
                    .orderBy("source_offset")
                    .collect()
                )
                self.assertEqual(len(rows), 3)
                self.assertEqual(rows[0]["record_status"], "VALID")
                self.assertEqual(rows[0]["event_type"], "view")
                self.assertEqual(rows[0]["raw_value"], ev1)
                self.assertEqual(rows[0]["source_topic"], raw_topic)
                self.assertEqual(rows[1]["event_type"], "cart")
                self.assertEqual(rows[2]["record_status"], "INVALID")
                self.assertEqual(rows[2]["raw_value"], bad)
                self.assertEqual(rows[2]["error_reason"], "deserialization_error")
            finally:
                try:
                    _manage_temp_topic(spark, cfg.bootstrap_servers, raw_topic, create=False)
                finally:
                    spark.stop()

    def test_b_cdc_stream_writes_c_u_d_and_tombstone_lossless(self) -> None:
        tag = uuid.uuid4().hex[:8]
        raw_topic = f"b4.it.raw.unused.{tag}"
        cdc_topic = f"b4.it.cdc.{tag}"

        def _env(op: str, before: dict | None, after: dict | None, lsn: int) -> str:
            return json.dumps(
                {
                    "schema": {"type": "struct", "name": "cdc.public.products.Envelope"},
                    "payload": {
                        "before": before,
                        "after": after,
                        "source": {
                            "version": "3.0.0.Final",
                            "connector": "postgresql",
                            "name": "cdc",
                            "ts_ms": 1798588656070,
                            "snapshot": "false",
                            "db": "ecommerce",
                            "schema": "public",
                            "table": "products",
                            "txId": lsn,
                            "lsn": lsn,
                        },
                        "op": op,
                        "ts_ms": 1798588656070,
                    },
                }
            )

        key_json = json.dumps({"schema": {"type": "struct"}, "payload": {"product_id": 999888}})
        with tempfile.TemporaryDirectory() as td:
            cfg = self._cfg(Path(td), raw_topic, cdc_topic)
            spark = build_delta_spark_session(cfg, with_kafka=True)
            _manage_temp_topic(spark, cfg.bootstrap_servers, cdc_topic, create=True)
            try:
                rows_in = [
                    (key_json, _env("c", None, {"product_id": 999888, "brand": "b4", "price": 100.0, "currency": "EUR"}, 1)),
                    (key_json, _env("u", None, {"product_id": 999888, "brand": "b4-upd", "price": 125.0, "currency": "EUR"}, 2)),
                    (key_json, _env("d", {"product_id": 999888, "price": 0.0, "currency": "EUR"}, None, 3)),
                    (key_json, None),  # tombstone
                ]
                spark.createDataFrame(rows_in, ["key", "value"]).coalesce(1).write.format("kafka").option(
                    "kafka.bootstrap.servers", cfg.bootstrap_servers
                ).option("topic", cdc_topic).save()

                runner = BronzeLakehouseRunner(cfg, spark=spark)
                runner.run(stream="cdc", available_now=True)

                rows = (
                    spark.read.format("delta")
                    .load(str(cfg.bronze_products_cdc_path))
                    .orderBy("source_offset")
                    .collect()
                )
                self.assertEqual(len(rows), 4)
                by_op = {r["op"]: r for r in rows}
                self.assertEqual(set(by_op.keys()), {"c", "u", "d", None})
                self.assertEqual(by_op["c"]["record_status"], "VALID")
                self.assertEqual(by_op["u"]["record_status"], "VALID")
                self.assertEqual(by_op["d"]["record_status"], "VALID")
                self.assertEqual(by_op[None]["record_status"], "TOMBSTONE")
                self.assertIsNotNone(by_op["c"]["schema_json"])
                self.assertIsNotNone(by_op["c"]["payload_json"])
                self.assertEqual(by_op["u"]["after"]["brand"], "b4-upd")
                self.assertIsNone(by_op["u"]["before"])
                self.assertTrue(by_op[None]["is_tombstone"])
                self.assertEqual(by_op[None]["product_id"], 999888)
            finally:
                try:
                    _manage_temp_topic(spark, cfg.bootstrap_servers, cdc_topic, create=False)
                finally:
                    spark.stop()

    def test_d_checkpoint_resume_prevents_duplicates(self) -> None:
        tag = uuid.uuid4().hex[:8]
        raw_topic = f"b4.it.ckpt.{tag}"
        cdc_topic = f"b4.it.ckpt.unused.{tag}"
        with tempfile.TemporaryDirectory() as td:
            cfg = self._cfg(Path(td), raw_topic, cdc_topic)
            spark = build_delta_spark_session(cfg, with_kafka=True)
            _manage_temp_topic(spark, cfg.bootstrap_servers, raw_topic, create=True)
            try:
                def _ev(pid: int) -> str:
                    return json.dumps(
                        {
                            "event_time": "2019-10-01 00:05:00 UTC",
                            "event_type": "view",
                            "product_id": pid,
                            "price": 50.0,
                            "user_id": 123,
                            "user_session": f"b4-ckpt-{tag}",
                        }
                    )

                spark.createDataFrame([(f"b4-ckpt-{tag}", _ev(1))], ["key", "value"]).write.format(
                    "kafka"
                ).option("kafka.bootstrap.servers", cfg.bootstrap_servers).option("topic", raw_topic).save()

                # Run 1 -> writes 1 row
                BronzeLakehouseRunner(cfg, spark=spark).run(stream="events", available_now=True)
                self.assertEqual(spark.read.format("delta").load(str(cfg.bronze_events_path)).count(), 1)

                # Run 2 (restart with same checkpoint, no new data) -> STILL 1 row (no dup!)
                BronzeLakehouseRunner(cfg, spark=spark).run(stream="events", available_now=True)
                self.assertEqual(spark.read.format("delta").load(str(cfg.bronze_events_path)).count(), 1)

                # Publish 1 new row -> Run 3 -> EXACTLY 2 rows!
                spark.createDataFrame([(f"b4-ckpt-{tag}", _ev(2))], ["key", "value"]).write.format(
                    "kafka"
                ).option("kafka.bootstrap.servers", cfg.bootstrap_servers).option("topic", raw_topic).save()
                BronzeLakehouseRunner(cfg, spark=spark).run(stream="events", available_now=True)
                self.assertEqual(spark.read.format("delta").load(str(cfg.bronze_events_path)).count(), 2)
            finally:
                try:
                    _manage_temp_topic(spark, cfg.bootstrap_servers, raw_topic, create=False)
                finally:
                    spark.stop()


if __name__ == "__main__":
    unittest.main()
