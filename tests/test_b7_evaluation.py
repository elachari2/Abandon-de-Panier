"""Unit tests for B7 Spark MLlib evaluation metrics & threshold study (Item 14)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StructField, StructType

from ml.evaluation import evaluate_predictions, evaluate_thresholds_on_validation
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session


class TestB7Evaluation(unittest.TestCase):
    """Covers mandatory B7 test item 14 (Accuracy, P, R, F1, ROC-AUC, PR-AUC, CM, per-class)."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        tmp = Path(tempfile.mkdtemp(prefix="b7_eval_"))
        cls.spark = build_delta_spark_session(
            DeltaLakeConfig(app_name="b7-test-eval", lakehouse_root=tmp, shuffle_partitions=2, log_level="ERROR"),
            with_kafka=False,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_exact_metrics_confusion_matrix_and_thresholds(self) -> None:
        schema = StructType(
            [
                StructField("label", DoubleType(), False),
                StructField("prediction", DoubleType(), False),
                StructField("rawPrediction", VectorUDT(), False),
                StructField("probability", VectorUDT(), False),
            ]
        )
        # 2 TP, 1 FP, 1 FN, 2 TN => total=6, acc=4/6, prec=2/3, rec=2/3, f1=2/3
        rows = [
            (1.0, 1.0, Vectors.dense([-2.0, 2.0]), Vectors.dense([0.1, 0.9])),
            (1.0, 1.0, Vectors.dense([-1.0, 1.0]), Vectors.dense([0.2, 0.8])),
            (1.0, 0.0, Vectors.dense([0.5, -0.5]), Vectors.dense([0.6, 0.4])),
            (0.0, 1.0, Vectors.dense([-0.2, 0.2]), Vectors.dense([0.45, 0.55])),
            (0.0, 0.0, Vectors.dense([1.5, -1.5]), Vectors.dense([0.85, 0.15])),
            (0.0, 0.0, Vectors.dense([2.5, -2.5]), Vectors.dense([0.95, 0.05])),
        ]
        preds = self.spark.createDataFrame(rows, schema=schema)
        m = evaluate_predictions(preds)
        self.assertEqual(m["confusion_matrix"], {"tp": 2, "fp": 1, "tn": 2, "fn": 1})
        self.assertAlmostEqual(m["accuracy"], round(4 / 6, 6))
        self.assertAlmostEqual(m["precision"], round(2 / 3, 6))
        self.assertAlmostEqual(m["recall"], round(2 / 3, 6))
        self.assertAlmostEqual(m["f1_score"], round(2 / 3, 6))
        self.assertGreater(m["roc_auc"], 0.8)
        self.assertGreater(m["pr_auc"], 0.7)
        self.assertEqual(m["per_class"]["class_0_abandoned"]["support"], 3)
        self.assertEqual(m["per_class"]["class_1_purchased"]["support"], 3)

        thr_rows = evaluate_thresholds_on_validation(preds, thresholds=(0.35, 0.5, 0.7))
        self.assertEqual(len(thr_rows), 3)
        # At 0.35, p1=0.4 becomes positive => recall=1.0 (3/3)
        self.assertAlmostEqual(thr_rows[0]["recall"], 1.0)


if __name__ == "__main__":
    unittest.main()
