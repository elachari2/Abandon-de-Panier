"""Unit tests for causal session-level feature engineering (Ticket 7)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import nbformat
import pandas as pd

from analytics.src.dataset_config import (
    EXPECTED_REES46_COLUMNS,
    NOTEBOOKS_DIR,
    PROCESSED_DATA_DIR,
)
from analytics.src.feature_engineering import (
    build_session_dataset_streaming,
    compute_session_features_from_events,
)


class TestFeatureEngineering(unittest.TestCase):
    """Validate causal feature calculation, zero-leakage guarantees, and missing handling."""

    def test_causal_cutoff_at_t0_prevents_future_leakage(self) -> None:
        # Session s1:
        # - 10:00:00 view prod 101 ($100) -> pre-t0
        # - 10:02:00 view prod 102 ($200) -> pre-t0
        # - 10:05:00 cart prod 101 ($100) -> t0_first_cart_time!
        # - 10:06:00 view prod 103 ($999) -> FUTURE (must NOT affect view_count, unique_viewed, avg_view_price!)
        # - 10:07:00 cart prod 103 ($999) -> FUTURE (must NOT affect cart_count, unique_added, total_cart_value!)
        # - 10:10:00 purchase prod 101 ($100) -> target_purchased = 1
        rows = [
            ("2019-10-01 10:00:00 UTC", "view", 101, 10, "a.b", "b1", 100.0, 1, "s1"),
            ("2019-10-01 10:02:00 UTC", "view", 102, 10, "a.b", "b1", 200.0, 1, "s1"),
            ("2019-10-01 10:05:00 UTC", "cart", 101, 10, "a.b", "b1", 100.0, 1, "s1"),
            ("2019-10-01 10:06:00 UTC", "view", 103, 10, "a.b", "b1", 999.0, 1, "s1"),
            ("2019-10-01 10:07:00 UTC", "cart", 103, 10, "a.b", "b1", 999.0, 1, "s1"),
            ("2019-10-01 10:10:00 UTC", "purchase", 101, 10, "a.b", "b1", 100.0, 1, "s1"),
            # Session s2: cart directly without view (missing average_view_price handled), no purchase
            ("2019-10-22 23:00:00 UTC", "cart", 201, 20, None, None, 0.0, 2, "s2"),
            # Session s3: purchase BEFORE cart, then abandoned cart -> target_purchased must be 0
            ("2019-10-27 08:00:00 UTC", "purchase", 301, 30, None, None, 50.0, 3, "s3"),
            ("2019-10-27 08:05:00 UTC", "cart", 302, 30, None, None, 75.0, 3, "s3"),
            # Session s4: view only -> excluded (no cart)
            ("2019-10-15 12:00:00 UTC", "view", 401, 40, None, None, 20.0, 4, "s4"),
        ]
        df = pd.DataFrame(rows, columns=list(EXPECTED_REES46_COLUMNS))
        feats = compute_session_features_from_events(df).set_index("user_session")

        self.assertEqual(set(feats.index), {"s1", "s2", "s3"})
        self.assertNotIn("remove_from_cart_count", feats.columns)

        # s1 strict causal assertions
        s1 = feats.loc["s1"]
        self.assertEqual(s1["view_count"], 2)
        self.assertEqual(s1["cart_count"], 1)
        self.assertEqual(s1["unique_products_viewed"], 2)
        self.assertEqual(s1["unique_products_added"], 1)
        self.assertAlmostEqual(s1["session_duration"], 300.0)
        self.assertAlmostEqual(s1["average_view_price"], 150.0)
        self.assertAlmostEqual(s1["total_cart_value"], 100.0)
        self.assertEqual(s1["session_start_hour"], 10)
        self.assertEqual(s1["session_day_of_week"], 1)  # 2019-10-01 is Tuesday
        self.assertEqual(s1["has_pre_cart_view"], 1)
        self.assertEqual(s1["has_zero_price_cart"], 0)
        self.assertEqual(s1["temporal_split"], "train")
        self.assertEqual(s1["target_purchased"], 1)

        # s2 direct cart without view + zero price
        s2 = feats.loc["s2"]
        self.assertEqual(s2["view_count"], 0)
        self.assertEqual(s2["has_pre_cart_view"], 0)
        self.assertAlmostEqual(s2["average_view_price"], 0.0)
        self.assertEqual(s2["has_zero_price_cart"], 1)
        self.assertAlmostEqual(s2["session_duration"], 0.0)
        self.assertEqual(s2["temporal_split"], "validation")
        self.assertEqual(s2["target_purchased"], 0)

        # s3 purchase before cart does not leak into target_purchased
        s3 = feats.loc["s3"]
        self.assertEqual(s3["temporal_split"], "test")
        self.assertEqual(s3["target_purchased"], 0)

    def test_remove_from_cart_included_only_when_present(self) -> None:
        rows = [
            ("2019-10-01 10:00:00 UTC", "view", 101, 10, "a.b", "b1", 100.0, 1, "s1"),
            ("2019-10-01 10:01:00 UTC", "remove_from_cart", 101, 10, "a.b", "b1", 100.0, 1, "s1"),
            ("2019-10-01 10:02:00 UTC", "cart", 101, 10, "a.b", "b1", 100.0, 1, "s1"),
        ]
        df = pd.DataFrame(rows, columns=list(EXPECTED_REES46_COLUMNS))
        feats = compute_session_features_from_events(df)
        self.assertIn("remove_from_cart_count", feats.columns)
        self.assertEqual(int(feats.loc[0, "remove_from_cart_count"]), 1)

    def test_streaming_builder_matches_in_memory_computation(self) -> None:
        rows = [
            "2019-10-01 10:00:00 UTC,view,101,10,a.b,b1,100.0,1,s1",
            "2019-10-01 10:02:00 UTC,view,102,10,a.b,b1,200.0,1,s1",
            "2019-10-01 10:05:00 UTC,cart,101,10,a.b,b1,100.0,1,s1",
            "2019-10-01 10:06:00 UTC,view,103,10,a.b,b1,999.0,1,s1",
            "2019-10-01 10:10:00 UTC,purchase,101,10,a.b,b1,100.0,1,s1",
            "2019-10-31 23:55:00 UTC,cart,201,20,,,50.0,2,s2",
        ]
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            csv_path = tmp_path / "mini.csv"
            out_path = tmp_path / "features.parquet"
            csv_path.write_text(
                ",".join(EXPECTED_REES46_COLUMNS) + "\n" + "\n".join(rows) + "\n",
                encoding="utf-8",
            )

            summary = build_session_dataset_streaming(
                csv_path=csv_path,
                output_path=out_path,
                chunksize=2,
            )
            self.assertEqual(summary["sessions_count"], 2)
            self.assertFalse(summary["has_remove_from_cart"])

            stream_df = pd.read_parquet(out_path).set_index("user_session")
            mem_df = compute_session_features_from_events(pd.read_csv(csv_path)).set_index("user_session")

            for col in (
                "view_count",
                "cart_count",
                "unique_products_viewed",
                "unique_products_added",
                "session_duration",
                "average_view_price",
                "total_cart_value",
                "session_start_hour",
                "session_day_of_week",
                "temporal_split",
                "target_purchased",
            ):
                self.assertEqual(stream_df.loc["s1", col], mem_df.loc["s1", col])
                self.assertEqual(stream_df.loc["s2", col], mem_df.loc["s2", col])

            self.assertEqual(stream_df.loc["s2", "temporal_split"], "right_censor_margin")

    def test_processed_session_dataset_and_executed_notebook_valid(self) -> None:
        nb_path = NOTEBOOKS_DIR / "04_feature_preparation.ipynb"
        pq_path = PROCESSED_DATA_DIR / "session_features_oct2019.parquet"

        self.assertTrue(nb_path.is_file(), f"Missing notebook: {nb_path}")
        self.assertTrue(pq_path.is_file(), f"Missing processed dataset: {pq_path}")
        self.assertGreater(pq_path.stat().st_size, 0)

        nb = nbformat.read(nb_path, as_version=4)
        code_cells = [c for c in nb.cells if c.cell_type == "code"]
        self.assertGreater(len(code_cells), 0)
        for idx, cell in enumerate(code_cells):
            self.assertIsNotNone(cell.execution_count, f"Code cell {idx} not executed")
            for output in cell.outputs:
                self.assertNotEqual(output.get("output_type"), "error", f"Error in cell {idx}")

        df = pd.read_parquet(pq_path)
        self.assertEqual(len(df), 573_097)
        self.assertEqual(int(df.isna().sum().sum()), 0)
        self.assertNotIn("remove_from_cart_count", df.columns)
        self.assertTrue((df["cart_count"] >= 1).all())
        self.assertTrue((df["session_duration"] >= 0.0).all())
        self.assertTrue(set(df["target_purchased"].unique()).issubset({0, 1}))


if __name__ == "__main__":
    unittest.main(verbosity=2)
