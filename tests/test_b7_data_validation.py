"""Unit tests for B7 ML data loading, validation, splits, and anti-leakage (Items 1-10)."""

from __future__ import annotations

import hashlib
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from ml.config import ML_FEATURE_COLUMNS, MLConfig
from ml.data_loader import load_ml_dataframe
from ml.data_validation import (
    DataValidationError,
    assert_feature_list_clean,
    prepare_ml_splits,
    validate_ml_dataset,
)
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session

SYNTH_ML_SCHEMA = StructType(
    [
        StructField("session_id_hash", StringType(), False),
        StructField("user_id_hash", StringType(), False),
        StructField("user_session_hash", StringType(), False),
        StructField("session_start_time", TimestampType(), False),
        StructField("t0_first_cart_time", TimestampType(), False),
        StructField("max_feature_event_time", TimestampType(), False),
        StructField("temporal_split", StringType(), False),
        StructField("is_multi_user_session", IntegerType(), False),
        StructField("view_count", IntegerType(), True),
        StructField("unique_products_viewed", IntegerType(), True),
        StructField("session_duration", DoubleType(), True),
        StructField("average_view_price", DoubleType(), True),
        StructField("total_cart_value", DoubleType(), True),
        StructField("session_start_hour", IntegerType(), True),
        StructField("session_day_of_week", IntegerType(), True),
        StructField("has_pre_cart_view", IntegerType(), True),
        StructField("has_zero_price_cart", IntegerType(), True),
        StructField("target_purchased", IntegerType(), True),
    ]
)


def make_synthetic_ml_df(spark: SparkSession, n_per_split: int = 20) -> DataFrame:
    """Build an explicitly isolated synthetic technical test dataset matching A3 schema & dates."""
    split_starts = {
        "train": datetime(2019, 10, 5, 10, 0, 0, tzinfo=timezone.utc),
        "validation": datetime(2019, 10, 22, 10, 0, 0, tzinfo=timezone.utc),
        "test": datetime(2019, 10, 27, 10, 0, 0, tzinfo=timezone.utc),
        "right_censor_margin": datetime(2019, 10, 31, 10, 0, 0, tzinfo=timezone.utc),
    }
    rows = []
    idx = 0
    for split_name, base_ts in split_starts.items():
        count = 4 if split_name == "right_censor_margin" else n_per_split
        for i in range(count):
            idx += 1
            y = int(i % 2)
            t0 = base_ts + timedelta(minutes=i * 5)
            start_t = t0 - timedelta(seconds=30 + y * 90 + (i % 15))
            sid = hashlib.sha256(f"sess:{idx}".encode()).hexdigest()
            uid = hashlib.sha256(f"user:{idx}".encode()).hexdigest()
            rows.append(
                (
                    sid,
                    uid,
                    sid,
                    start_t,
                    t0,
                    t0,
                    split_name,
                    0,
                    int(2 + y * 4 + (i % 3)),
                    int(1 + y * 2),
                    float(30 + y * 90 + (i % 15)),
                    float(80.0 + y * 60.0 + (i % 10)),
                    float(100.0 + y * 120.0 + (i % 20)),
                    int(start_t.hour),
                    int(start_t.weekday()),
                    1,
                    0,
                    y,
                )
            )
    return spark.createDataFrame(rows, schema=SYNTH_ML_SCHEMA)


class TestB7DataValidation(unittest.TestCase):
    """Covers mandatory B7 test items 1 through 10."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="b7_val_"))
        cls.spark = build_delta_spark_session(
            DeltaLakeConfig(app_name="b7-test-val", lakehouse_root=tmp, shuffle_partitions=2, log_level="ERROR"),
            with_kafka=False,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def _cfg(self, allow_null: bool = False) -> MLConfig:
        return MLConfig(min_rows_per_split=10, allow_null_imputation=allow_null)

    # 1. Dataset loading (Delta and Parquet)
    def test_01_load_delta_and_parquet(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=12)
        with tempfile.TemporaryDirectory() as td:
            d_path = Path(td) / "delta_ds"
            p_path = Path(td) / "parquet_ds"
            df.write.format("delta").save(str(d_path))
            df.write.parquet(str(p_path))
            self.assertEqual(load_ml_dataframe(self.spark, d_path).count(), df.count())
            self.assertEqual(load_ml_dataframe(self.spark, p_path).count(), df.count())

    # 2. Exact 9 A3 features enforced; constant & forbidden columns rejected
    def test_02_nine_features_and_forbidden_columns(self) -> None:
        assert_feature_list_clean(ML_FEATURE_COLUMNS)
        for bad_col in ("cart_count", "unique_products_added", "target_purchased", "temporal_split", "user_id"):
            with self.assertRaises(DataValidationError):
                assert_feature_list_clean(list(ML_FEATURE_COLUMNS) + [bad_col])

    # 3. Binary label check ({0, 1} only)
    def test_03_binary_labels_validation(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=12)
        bad = df.withColumn(
            "target_purchased",
            F.when(F.col("temporal_split") == "train", F.lit(2)).otherwise(F.col("target_purchased")),
        )
        rep = validate_ml_dataset(bad, self._cfg())
        self.assertFalse(rep.is_valid)
        self.assertTrue(any("Non-binary" in e for e in rep.errors))

    # 4. Null value detection
    def test_04_null_detection(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=12)
        with_null = df.withColumn(
            "average_view_price",
            F.when(F.col("temporal_split") == "train", F.lit(None).cast("double")).otherwise(F.col("average_view_price")),
        )
        rep = validate_ml_dataset(with_null, self._cfg(allow_null=False))
        self.assertFalse(rep.is_valid)
        self.assertIn("average_view_price", rep.stats["null_counts"])

    # 5. Infinite (+/-Inf) and NaN detection
    def test_05_infinite_and_nan_detection(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=12)
        with_inf = df.withColumn(
            "session_duration",
            F.when(F.col("temporal_split") == "validation", F.lit(float("inf"))).otherwise(F.col("session_duration")),
        )
        rep = validate_ml_dataset(with_inf, self._cfg())
        self.assertFalse(rep.is_valid)
        self.assertIn("session_duration", rep.stats["non_finite_counts"])

    # 6. Duplicate session detection
    def test_06_duplicate_session_detection(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=12)
        dup_df = df.unionByName(df.limit(1))
        rep = validate_ml_dataset(dup_df, self._cfg())
        self.assertFalse(rep.is_valid)
        self.assertGreater(rep.stats["duplicate_sessions"], 0)

    # 7 & 8. Multi-user exclusion and right_censor_margin exclusion
    def test_07_08_multi_user_and_right_censor_exclusions(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=14)
        # Mark 2 rows in train as multi-user
        first_id = df.filter("temporal_split = 'train'").select("session_id_hash").first()[0]
        tagged = df.withColumn(
            "is_multi_user_session",
            F.when(F.col("session_id_hash") == F.lit(first_id), F.lit(1)).otherwise(F.lit(0)),
        )
        splits, stats = prepare_ml_splits(tagged, self._cfg())
        self.assertEqual(stats["multi_user_sessions_excluded"], 1)
        self.assertEqual(stats["right_censor_margin_excluded"], 4)
        self.assertEqual(splits["train"].count(), 13)
        self.assertEqual(splits["validation"].count(), 14)
        self.assertEqual(splits["test"].count(), 14)

    # 9. Chronological split bounds & non-overlap enforcement
    def test_09_chronological_splits_enforced(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=12)
        ok_rep = validate_ml_dataset(df, self._cfg())
        self.assertTrue(ok_rep.is_valid, ok_rep.errors)

        # Corrupt validation dates to overlap with train (1970 bug / out-of-order)
        corrupted = df.withColumn(
            "t0_first_cart_time",
            F.when(F.col("temporal_split") == "validation", F.to_timestamp(F.lit("1970-01-19 04:00:00")))
            .otherwise(F.col("t0_first_cart_time")),
        )
        bad_rep = validate_ml_dataset(corrupted, self._cfg())
        self.assertFalse(bad_rep.is_valid)
        self.assertTrue(any("overlap" in e.lower() or "pre-2019" in e.lower() for e in bad_rep.errors))

    # 10. Temporal Data Leakage detection (max_feature_event_time > t0)
    def test_10_temporal_leakage_detected(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=12)
        leaked = df.withColumn(
            "max_feature_event_time",
            F.expr("t0_first_cart_time + INTERVAL 30 SECONDS"),
        )
        rep = validate_ml_dataset(leaked, self._cfg())
        self.assertFalse(rep.is_valid)
        self.assertTrue(any("Temporal data leakage" in e for e in rep.errors))


if __name__ == "__main__":
    unittest.main()
