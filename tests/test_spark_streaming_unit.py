"""Pure PySpark unit tests for streaming/spark (Ticket B3).

Runs natively with PySpark 3.5.3 + JDK 17 (no Docker, no Kafka, no winutils needed).
Covers all 12 unit test scenarios required by Ticket B3.
"""

from __future__ import annotations

import json
import unittest
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from streaming.spark.config import SparkStreamingConfig
from streaming.spark.error_handler import build_dlq_dataframe
from streaming.spark.processors.events_processor import (
    process_rees46_events,
    transform_rees46_stream,
)
from streaming.spark.processors.products_cdc_processor import (
    process_products_cdc,
    transform_products_cdc_stream,
)
from streaming.spark.spark_session import build_spark_session
from streaming.spark.validators import STATUS_INVALID, STATUS_TOMBSTONE, STATUS_VALID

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


class TestSparkStreamingUnit(unittest.TestCase):
    """Covers all 12 unit test requirements of Ticket B3."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        cfg = SparkStreamingConfig(app_name="b3-unit-tests", shuffle_partitions=2, log_level="ERROR")
        cls.spark = build_spark_session(cfg, with_kafka=False)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def _df(self, rows: list[tuple]) -> object:
        now = datetime(2026, 12, 30, 0, 0, 0, tzinfo=timezone.utc)
        prepared = [
            (k, v, t, int(p), int(o), ts if ts is not None else now)
            for (k, v, t, p, o, ts) in rows
        ]
        return self.spark.createDataFrame(prepared, schema=KAFKA_RAW_SCHEMA)

    def _cdc_key(self, pid: int) -> str:
        return json.dumps({"schema": {"type": "struct"}, "payload": {"product_id": pid}})

    def _cdc_envelope(
        self,
        op: str,
        before: dict | None,
        after: dict | None,
        table: str = "products",
        lsn: int = 100,
        ts_ms: int = 1798588656070,
    ) -> str:
        return json.dumps(
            {
                "schema": {"type": "struct"},
                "payload": {
                    "before": before,
                    "after": after,
                    "source": {
                        "version": "3.0.0.Final",
                        "connector": "postgresql",
                        "name": "cdc",
                        "ts_ms": ts_ms,
                        "snapshot": "false",
                        "db": "ecommerce",
                        "schema": "public",
                        "table": table,
                        "txId": 1,
                        "lsn": lsn,
                    },
                    "op": op,
                    "ts_ms": ts_ms,
                },
            }
        )

    # 1. REES46 JSON deserialization
    def test_01_rees46_json_deserialization(self) -> None:
        val = json.dumps(
            {
                "event_time": "2019-10-01 00:00:05 UTC",
                "event_type": "view",
                "product_id": 1480613,
                "category_id": 2053013561092866779,
                "category_code": "computers.desktop",
                "brand": "pulser",
                "price": 908.62,
                "user_id": 512742880,
                "user_session": "s-01",
            }
        )
        rows = transform_rees46_stream(self._df([("s-01", val, "ecommerce.raw.events", 0, 10, None)])).collect()
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual(r["validation_status"], STATUS_VALID)
        self.assertEqual(r["product_id"], 1480613)
        self.assertAlmostEqual(r["price"], 908.62)
        self.assertEqual(r["user_session"], "s-01")

    # 2. Mandatory field validation
    def test_02_rees46_missing_mandatory_fields(self) -> None:
        val = json.dumps({"event_time": "2019-10-01 00:00:05 UTC", "event_type": "cart", "price": 10.0})
        valid_df, invalid_df = process_rees46_events(self._df([("s-bad", val, "ecommerce.raw.events", 0, 1, None)]))
        self.assertEqual(valid_df.count(), 0)
        inv = invalid_df.collect()[0]
        self.assertEqual(inv["validation_status"], STATUS_INVALID)
        self.assertIn("invalid_product_id", inv["error_reason"])
        self.assertIn("invalid_user_id", inv["error_reason"])
        self.assertIn("missing_user_session", inv["error_reason"])

    # 3. Timestamp conversion
    def test_03_rees46_timestamp_conversion(self) -> None:
        good = json.dumps(
            {
                "event_time": "2019-10-01 12:34:56 UTC",
                "event_type": "purchase",
                "product_id": 10,
                "price": 50.0,
                "user_id": 1,
                "user_session": "s-ts",
            }
        )
        bad = json.dumps(
            {
                "event_time": "invalid-date",
                "event_type": "view",
                "product_id": 10,
                "price": 50.0,
                "user_id": 1,
                "user_session": "s-ts",
            }
        )
        rows = {
            r["source_offset"]: r
            for r in transform_rees46_stream(
                self._df(
                    [
                        ("s-ts", good, "ecommerce.raw.events", 0, 1, None),
                        ("s-ts", bad, "ecommerce.raw.events", 0, 2, None),
                    ]
                )
            ).collect()
        }
        self.assertEqual(rows[1]["validation_status"], STATUS_VALID)
        self.assertIsNotNone(rows[1]["event_ts"])
        self.assertEqual(rows[2]["validation_status"], STATUS_INVALID)
        self.assertIn("invalid_or_missing_event_time", rows[2]["error_reason"])

    # 4. Null optional fields handled cleanly
    def test_04_rees46_null_optional_fields(self) -> None:
        val = json.dumps(
            {
                "event_time": "2019-10-01 00:00:00 UTC",
                "event_type": "view",
                "product_id": 42,
                "category_id": None,
                "category_code": None,
                "brand": None,
                "price": 0.0,
                "user_id": 7,
                "user_session": "s-null",
            }
        )
        r = transform_rees46_stream(self._df([("s-null", val, "ecommerce.raw.events", 0, 5, None)])).collect()[0]
        self.assertEqual(r["validation_status"], STATUS_VALID)
        self.assertIsNone(r["category_id"])
        self.assertIsNone(r["category_code"])
        self.assertIsNone(r["brand"])

    # 5. Invalid events detected (malformed JSON, remove_from_cart, negative price)
    def test_05_rees46_invalid_events_and_dlq_format(self) -> None:
        bad_json = "{not valid json"
        rem_evt = json.dumps(
            {
                "event_time": "2019-10-01 00:00:00 UTC",
                "event_type": "remove_from_cart",
                "product_id": 10,
                "price": 10.0,
                "user_id": 1,
                "user_session": "s1",
            }
        )
        neg_price = json.dumps(
            {
                "event_time": "2019-10-01 00:00:00 UTC",
                "event_type": "cart",
                "product_id": 10,
                "price": -3.5,
                "user_id": 1,
                "user_session": "s1",
            }
        )
        valid_df, invalid_df = process_rees46_events(
            self._df(
                [
                    ("k1", bad_json, "ecommerce.raw.events", 0, 1, None),
                    ("s1", rem_evt, "ecommerce.raw.events", 0, 2, None),
                    ("s1", neg_price, "ecommerce.raw.events", 0, 3, None),
                ]
            )
        )
        self.assertEqual(valid_df.count(), 0)
        dlq_rows = build_dlq_dataframe(invalid_df, error_type="rees46_validation_error").collect()
        self.assertEqual(len(dlq_rows), 3)
        parsed_dlq = json.loads(dlq_rows[0]["value"])
        self.assertEqual(parsed_dlq["source_topic"], "ecommerce.raw.events")
        self.assertEqual(parsed_dlq["source_partition"], 0)
        self.assertIn("deserialization_error", parsed_dlq["error_reason"])

    # 6. Debezium `{schema, payload}` envelope parsing
    def test_06_debezium_envelope_parsing(self) -> None:
        val = self._cdc_envelope(
            op="c",
            before=None,
            after={"product_id": 999, "brand": "samsung", "price": 199.99, "currency": "EUR", "created_at": "2026-12-29T23:57:35.512193Z", "updated_at": "2026-12-29T23:57:35.512193Z"},
            lsn=26663584,
        )
        r = transform_products_cdc_stream(self._df([(self._cdc_key(999), val, "cdc.public.products", 0, 0, None)])).collect()[0]
        self.assertEqual(r["validation_status"], STATUS_VALID)
        self.assertEqual(r["source_db"], "ecommerce")
        self.assertEqual(r["source_schema"], "public")
        self.assertEqual(r["source_table"], "products")
        self.assertEqual(r["source_lsn"], 26663584)

    # 7. CDC INSERT (`op='c'`)
    def test_07_cdc_insert(self) -> None:
        val = self._cdc_envelope(op="c", before=None, after={"product_id": 101, "brand": "apple", "price": 999.0, "currency": "EUR"})
        valid_df, tomb_df, inv_df = process_products_cdc(self._df([(self._cdc_key(101), val, "cdc.public.products", 0, 1, None)]))
        self.assertEqual(valid_df.count(), 1)
        self.assertEqual(tomb_df.count(), 0)
        self.assertEqual(inv_df.count(), 0)
        self.assertEqual(valid_df.collect()[0]["cdc_op"], "c")

    # 8. CDC UPDATE (`op='u'`) with `before=null` MUST be VALID
    def test_08_cdc_update_with_null_before_is_valid(self) -> None:
        val = self._cdc_envelope(op="u", before=None, after={"product_id": 101, "brand": "apple", "price": 899.0, "currency": "EUR"})
        valid_df, _tomb_df, inv_df = process_products_cdc(self._df([(self._cdc_key(101), val, "cdc.public.products", 0, 2, None)]))
        self.assertEqual(inv_df.count(), 0)
        row = valid_df.collect()[0]
        self.assertEqual(row["validation_status"], STATUS_VALID)
        self.assertEqual(row["cdc_op"], "u")
        self.assertIsNone(row["before"])
        self.assertAlmostEqual(row["price"], 899.0)

    # 9. CDC DELETE (`op='d'`)
    def test_09_cdc_delete(self) -> None:
        val = self._cdc_envelope(op="d", before={"product_id": 101, "price": 0.0, "currency": "EUR"}, after=None)
        row = transform_products_cdc_stream(self._df([(self._cdc_key(101), val, "cdc.public.products", 0, 3, None)])).collect()[0]
        self.assertEqual(row["validation_status"], STATUS_VALID)
        self.assertEqual(row["cdc_op"], "d")
        self.assertEqual(row["cdc_product_id"], 101)
        self.assertIsNone(row["after"])

    # 10. Tombstone (`value=null`) explicitly classified as TOMBSTONE without error
    def test_10_cdc_tombstone_no_error(self) -> None:
        valid_df, tomb_df, inv_df = process_products_cdc(self._df([(self._cdc_key(101), None, "cdc.public.products", 0, 4, None)]))
        self.assertEqual(valid_df.count(), 0)
        self.assertEqual(inv_df.count(), 0)
        tomb = tomb_df.collect()[0]
        self.assertEqual(tomb["validation_status"], STATUS_TOMBSTONE)
        self.assertTrue(tomb["is_tombstone"])
        self.assertEqual(tomb["cdc_product_id"], 101)
        self.assertIsNone(tomb["error_reason"])

    # 11. Kafka offsets and metadata preserved accurately (even for duplicate sessions)
    def test_11_offsets_preserved_and_same_session_not_dropped(self) -> None:
        e1 = json.dumps({"event_time": "2019-10-01 00:00:01 UTC", "event_type": "view", "product_id": 1, "price": 10.0, "user_id": 1, "user_session": "same-s"})
        e2 = json.dumps({"event_time": "2019-10-01 00:00:02 UTC", "event_type": "cart", "product_id": 1, "price": 10.0, "user_id": 1, "user_session": "same-s"})
        rows = transform_rees46_stream(
            self._df([("same-s", e1, "ecommerce.raw.events", 2, 100, None), ("same-s", e2, "ecommerce.raw.events", 2, 101, None)])
        ).orderBy("source_offset").collect()
        self.assertEqual(len(rows), 2)
        self.assertEqual([(r["source_partition"], r["source_offset"]) for r in rows], [(2, 100), (2, 101)])

    # 12. Transformation error / invalid CDC payload isolated without crashing
    def test_12_invalid_cdc_payload_isolated(self) -> None:
        bad_op = self._cdc_envelope(op="z", before=None, after={"product_id": 101, "price": 10.0})
        missing_after = self._cdc_envelope(op="u", before=None, after=None)
        malformed = "{broken cdc"
        valid_df, tomb_df, inv_df = process_products_cdc(
            self._df(
                [
                    (self._cdc_key(101), bad_op, "cdc.public.products", 0, 10, None),
                    (self._cdc_key(101), missing_after, "cdc.public.products", 0, 11, None),
                    (self._cdc_key(101), malformed, "cdc.public.products", 0, 12, None),
                ]
            )
        )
        self.assertEqual(valid_df.count(), 0)
        self.assertEqual(tomb_df.count(), 0)
        self.assertEqual(inv_df.count(), 3)


if __name__ == "__main__":
    unittest.main()
