"""Unit tests for Data Quality / Great Expectations suite (Ticket B5)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import pandas as pd

from analytics.src.dataset_config import CANONICAL_ML_DATASET_PATH
from quality.expectations_suite import validate_causal_ml_dataset, validate_events_dataframe


class TestB5Quality(unittest.TestCase):
    """Verify quality checks, quarantine isolation, and causal dataset validation."""

    def test_invalid_rows_quarantined_not_silently_dropped(self) -> None:
        df = pd.DataFrame(
            [
                {
                    "event_time": "2019-10-01 10:00:00 UTC",
                    "event_type": "cart",
                    "product_id": 100,
                    "price": 25.0,
                    "user_id": 1,
                    "user_session": "s1",
                },
                {
                    "event_time": "BAD_TS",
                    "event_type": "remove_from_cart",
                    "product_id": 100,
                    "price": -5.0,
                    "user_id": 1,
                    "user_session": None,
                },
            ]
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            q_path = Path(tmpdir) / "quarantine.parquet"
            r_path = Path(tmpdir) / "report.json"
            report = validate_events_dataframe(df, quarantine_path=q_path, report_path=r_path)
            self.assertFalse(report["success"])
            self.assertEqual(report["valid_rows"], 1)
            self.assertEqual(report["invalid_rows"], 1)
            self.assertTrue(q_path.is_file())
            self.assertTrue(r_path.is_file())
            q_df = pd.read_parquet(q_path)
            self.assertIn("rejection_reasons", q_df.columns)
            self.assertIn("invalid_price", q_df.loc[0, "rejection_reasons"])

    def test_causal_parquet_passes_b5_validation(self) -> None:
        report = validate_causal_ml_dataset(CANONICAL_ML_DATASET_PATH)
        self.assertTrue(report["success"], report)
        self.assertEqual(report["total_rows"], 573_046)
        self.assertEqual(report["session_key_column"], "session_id_hash")
        self.assertTrue(report["raw_pii_absent"])

    def test_corrupted_1970_single_class_parquet_rejected(self) -> None:
        """Regression guard (ACT-A06): reject single-class / 1970-date corrupted datasets."""
        df = pd.DataFrame(
            {
                "user_session": ["s1", "s2"],
                "t0_first_cart_time": pd.to_datetime(
                    ["1970-01-19 03:20:00 UTC", "1970-01-19 03:21:00 UTC"], utc=True
                ),
                "temporal_split": ["train", "train"],
                "session_duration": [0.0, 1.0],
                "view_count": [1, 2],
                "target_purchased": [1, 1],
            }
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            bad_pq = Path(tmpdir) / "corrupted.parquet"
            df.to_parquet(bad_pq, index=False)
            report = validate_causal_ml_dataset(bad_pq)
            self.assertFalse(report["success"])
            failed = {e["expectation"] for e in report["expectations"] if not e["success"]}
            self.assertIn("expect_binary_target_purchased_both_classes", failed)
            self.assertIn("expect_required_temporal_splits_present", failed)
            self.assertIn("expect_t0_first_cart_time_within_oct_2019_utc", failed)


if __name__ == "__main__":
    unittest.main()
