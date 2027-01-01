"""Unit tests for Delta Lake 3.3.1 Bronze Lakehouse (Ticket B4).

Covers all 10 unit test scenarios required by B4 without needing Kafka.
Runs inside `panier-abandon-spark-b3` (`apache/spark:3.5.3-python3` + Delta 3.3.1).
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
from streaming.lakehouse.delta_tables import (
    BRONZE_EVENTS_SCHEMA,
    BRONZE_PRODUCTS_CDC_SCHEMA,
    build_delta_spark_session,
    init_bronze_tables,
    is_delta_table,
)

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


class TestB4DeltaBronzeUnit(unittest.TestCase):
    """Covers all 10 unit test scenarios for Ticket B4."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="b4_unit_"))
        cfg = DeltaLakeConfig(
            app_name="b4-unit-tests",
            lakehouse_root=tmp,
            shuffle_partitions=2,
            log_level="ERROR",
        )
        cls.spark = build_delta_spark_session(cfg, with_kafka=False)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def _df(self, rows: list[tuple]) -> object:
        now = datetime(2026, 12, 30, 0, 30, 0, tzinfo=timezone.utc)
        prepared = [
            (k, v, t, int(p), int(o), ts if ts is not None else now)
            for (k, v, t, p, o, ts) in rows
        ]
        return self.spark.createDataFrame(prepared, schema=KAFKA_RAW_SCHEMA)

    def _cdc_key(self, pid: int) -> str:
        return json.dumps({"schema": {"type": "struct"}, "payload": {"product_id": pid}})

    def _cdc_val(
        self,
        op: str,
        before: dict | None,
        after: dict | None,
        tx: dict | None = None,
    ) -> str:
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
                        "txId": 749,
                        "lsn": 26663584,
                    },
                    "transaction": tx,
                    "op": op,
                    "ts_ms": 1798588656070,
                },
            }
        )

    # 1. Delta Lake configuration
    def test_01_delta_config_validation(self) -> None:
        cfg = DeltaLakeConfig(lakehouse_root=Path("/tmp/test_lh"))
        self.assertEqual(cfg.schema_evolution_policy, "strict")
        self.assertFalse(cfg.merge_schema)
        with self.assertRaises(ValueError):
            DeltaLakeConfig(schema_evolution_policy="unsafe")
        with self.assertRaises(ValueError):
            DeltaLakeConfig(bronze_events_table="same", bronze_products_cdc_table="same")

    # 2. Idempotent Bronze tables creation (never overwrites existing data)
    def test_02_init_bronze_tables_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = DeltaLakeConfig(lakehouse_root=Path(td))
            res1 = init_bronze_tables(self.spark, cfg)
            self.assertTrue(res1[0]["created_now"])
            self.assertTrue(res1[1]["created_now"])
            self.assertTrue(is_delta_table(cfg.bronze_events_path))
            self.assertTrue(is_delta_table(cfg.bronze_products_cdc_path))

            # Second init must NOT recreate or overwrite
            res2 = init_bronze_tables(self.spark, cfg)
            self.assertFalse(res2[0]["created_now"])
            self.assertFalse(res2[1]["created_now"])

    # 3. RAW schema validation
    def test_03_bronze_events_schema_columns(self) -> None:
        expected = [
            "event_time", "event_type", "product_id", "category_id", "category_code",
            "brand", "price", "user_id", "user_session", "raw_value", "kafka_key",
            "record_status", "error_reason", "ingestion_timestamp", "ingestion_date",
            "source_topic", "source_partition", "source_offset", "kafka_timestamp",
        ]
        self.assertEqual(BRONZE_EVENTS_SCHEMA.fieldNames(), expected)

    # 4. CDC schema validation
    def test_04_bronze_products_cdc_schema_columns(self) -> None:
        expected = [
            "kafka_key", "raw_value", "schema_json", "payload_json", "op", "product_id",
            "before", "after", "source", "ts_ms", "transaction_json", "is_tombstone",
            "record_status", "error_reason", "ingestion_timestamp", "ingestion_date",
            "source_topic", "source_partition", "source_offset", "kafka_timestamp",
        ]
        self.assertEqual(BRONZE_PRODUCTS_CDC_SCHEMA.fieldNames(), expected)

    # 5. Kafka metadata attached properly
    def test_05_kafka_metadata_preserved(self) -> None:
        val = json.dumps(
            {
                "event_time": "2019-10-01 00:00:05 UTC",
                "event_type": "view",
                "product_id": 1480613,
                "price": 908.62,
                "user_id": 512742880,
                "user_session": "s-meta",
            }
        )
        row = prepare_bronze_events_df(self._df([("s-meta", val, "ecommerce.raw.events", 2, 42, None)])).collect()[0]
        self.assertEqual(row["source_topic"], "ecommerce.raw.events")
        self.assertEqual(row["source_partition"], 2)
        self.assertEqual(row["source_offset"], 42)
        self.assertIsNotNone(row["ingestion_timestamp"])
        self.assertIsNotNone(row["ingestion_date"])
        self.assertIsNotNone(row["kafka_timestamp"])

    # 6. Valid REES46 event processing
    def test_06_valid_rees46_event(self) -> None:
        val = json.dumps(
            {
                "event_time": "2019-10-01 00:00:05 UTC",
                "event_type": "cart",
                "product_id": 1004856,
                "category_id": 2053013555631882655,
                "category_code": "electronics.smartphone",
                "brand": "samsung",
                "price": 130.76,
                "user_id": 541312140,
                "user_session": "s-ok",
            }
        )
        row = prepare_bronze_events_df(self._df([("s-ok", val, "ecommerce.raw.events", 0, 1, None)])).collect()[0]
        self.assertEqual(row["record_status"], "VALID")
        self.assertIsNone(row["error_reason"])
        self.assertEqual(row["raw_value"], val)

    # 7. Invalid RAW and CDC messages preserved traceably
    def test_07_invalid_messages_preserved_in_bronze(self) -> None:
        bad_raw = "{not-json"
        r_ev = prepare_bronze_events_df(self._df([("k-bad", bad_raw, "ecommerce.raw.events", 0, 9, None)])).collect()[0]
        self.assertEqual(r_ev["record_status"], "INVALID")
        self.assertEqual(r_ev["error_reason"], "deserialization_error")
        self.assertEqual(r_ev["raw_value"], bad_raw)

        bad_cdc = "{bad-cdc"
        r_cdc = prepare_bronze_products_cdc_df(self._df([(self._cdc_key(99), bad_cdc, "cdc.public.products", 0, 7, None)])).collect()[0]
        self.assertEqual(r_cdc["record_status"], "INVALID")
        self.assertEqual(r_cdc["error_reason"], "deserialization_error")
        self.assertFalse(r_cdc["is_tombstone"])

    # 8. CDC tombstone explicitly preserved
    def test_08_cdc_tombstone_handled_explicitly(self) -> None:
        r_tomb = prepare_bronze_products_cdc_df(self._df([(self._cdc_key(999), None, "cdc.public.products", 0, 3, None)])).collect()[0]
        self.assertTrue(r_tomb["is_tombstone"])
        self.assertEqual(r_tomb["record_status"], "TOMBSTONE")
        self.assertIsNone(r_tomb["error_reason"])
        self.assertEqual(r_tomb["product_id"], 999)
        self.assertIsNone(r_tomb["raw_value"])

    # 9. Zero metadata loss across real Delta write/read round-trip
    def test_09_cdc_envelope_round_trip_delta_lossless(self) -> None:
        tx_meta = {"id": "tx-42", "total_order": 1, "data_collection_order": 1}
        val_c = self._cdc_val("c", None, {"product_id": 500, "brand": "apple", "price": 999.0, "currency": "EUR"}, tx=tx_meta)
        val_u = self._cdc_val("u", None, {"product_id": 500, "brand": "apple", "price": 899.0, "currency": "EUR"})
        df = prepare_bronze_products_cdc_df(
            self._df(
                [
                    (self._cdc_key(500), val_c, "cdc.public.products", 0, 0, None),
                    (self._cdc_key(500), val_u, "cdc.public.products", 0, 1, None),
                ]
            )
        )
        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "cdc_delta"
            df.write.format("delta").partitionBy("ingestion_date").save(str(target))
            back = self.spark.read.format("delta").load(str(target)).orderBy("source_offset").collect()
            self.assertEqual(len(back), 2)
            self.assertIsNotNone(back[0]["schema_json"])
            self.assertIsNotNone(back[0]["payload_json"])
            self.assertIn("tx-42", back[0]["transaction_json"])
            self.assertEqual(back[1]["op"], "u")
            self.assertEqual(back[1]["record_status"], "VALID")
            self.assertIsNone(back[1]["before"])

    # 10. Distinct persistent checkpoints (never colliding with B3)
    def test_10_checkpoints_distinct_and_isolated_from_b3(self) -> None:
        cfg = DeltaLakeConfig(lakehouse_root=Path("/opt/lakehouse"))
        self.assertNotEqual(cfg.checkpoint_events_dir, cfg.checkpoint_cdc_dir)
        self.assertNotIn("checkpoints/spark", str(cfg.checkpoint_events_dir).replace("\\", "/"))
        self.assertNotIn("checkpoints/spark", str(cfg.checkpoint_cdc_dir).replace("\\", "/"))


if __name__ == "__main__":
    unittest.main()
