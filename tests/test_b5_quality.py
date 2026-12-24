"""Unit tests for Data Quality / Great Expectations suite (Ticket B5)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import pandas as pd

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
        pq = Path("analytics/data/processed/session_features_oct2019.parquet")
        report = validate_causal_ml_dataset(pq)
        self.assertTrue(report["success"])
        self.assertEqual(report["total_rows"], 573_046)


if __name__ == "__main__":
    unittest.main()
