"""Unit tests for B7 Spark MLlib preprocessing (Item 11: VectorAssembler, Imputer, Scaler)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.feature import ImputerModel, StandardScalerModel, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ml.config import ML_FEATURE_COLUMNS, MLConfig
from ml.data_validation import prepare_ml_splits
from ml.preprocessing import build_preprocessing_stages
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session
from tests.test_b7_data_validation import make_synthetic_ml_df


class TestB7Preprocessing(unittest.TestCase):
    """Covers mandatory B7 test item 11 (train-only Imputer/Scaler + VectorAssembler)."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="b7_prep_"))
        cls.spark = build_delta_spark_session(
            DeltaLakeConfig(app_name="b7-test-prep", lakehouse_root=tmp, shuffle_partitions=2, log_level="ERROR"),
            with_kafka=False,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_vector_assembler_and_train_only_scaler(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=16)
        splits, _ = prepare_ml_splits(df, MLConfig(min_rows_per_split=10))

        stages = build_preprocessing_stages(ML_FEATURE_COLUMNS, use_imputer=False, use_scaler=True)
        self.assertEqual(len(stages), 2)
        self.assertIsInstance(stages[0], VectorAssembler)

        model = Pipeline(stages=stages).fit(splits["train"])
        scaler_model = model.stages[1]
        self.assertIsInstance(scaler_model, StandardScalerModel)

        # Verify scaler learned mean strictly from train (not validation/test)
        expected_train_mean = float(splits["train"].agg(F.avg("total_cart_value")).collect()[0][0])
        idx_cart_val = ML_FEATURE_COLUMNS.index("total_cart_value")
        self.assertAlmostEqual(float(scaler_model.mean[idx_cart_val]), expected_train_mean, places=5)

        val_out = model.transform(splits["validation"])
        vec = val_out.select("features").first()[0]
        self.assertEqual(len(vec), len(ML_FEATURE_COLUMNS))

    def test_imputer_learned_strictly_on_train(self) -> None:
        df = make_synthetic_ml_df(self.spark, n_per_split=16)
        # Put a null only in validation to verify train median fills it without error
        val_id = df.filter("temporal_split = 'validation'").select("session_id_hash").first()[0]
        with_val_null = df.withColumn(
            "average_view_price",
            F.when(F.col("session_id_hash") == F.lit(val_id), F.lit(None).cast("double"))
            .otherwise(F.col("average_view_price")),
        )
        splits, _ = prepare_ml_splits(with_val_null, MLConfig(min_rows_per_split=10, allow_null_imputation=True))

        stages = build_preprocessing_stages(ML_FEATURE_COLUMNS, use_imputer=True, use_scaler=False)
        fitted = Pipeline(stages=stages).fit(splits["train"])
        self.assertIsInstance(fitted.stages[0], ImputerModel)
        transformed_val = fitted.transform(splits["validation"])
        self.assertEqual(transformed_val.filter(F.col("features").isNull()).count(), 0)


if __name__ == "__main__":
    unittest.main()
