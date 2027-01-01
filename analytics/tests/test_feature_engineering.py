"""Unit tests for causal session-level feature engineering (Ticket 7)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import nbformat
import pandas as pd

from analytics.src.dataset_config import (
    CANONICAL_ML_DATASET_PATH,
    EXPECTED_REES46_COLUMNS,
    NOTEBOOKS_DIR,
)
from analytics.src.feature_engineering import (
    BASE_MODEL_FEATURES,
    CONSTANT_FEATURES_AT_T0,
    build_session_dataset_streaming,
    compute_session_features_from_events,
    prepare_training_dataset,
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
            # Global T_max marker >= 2h after s3 so s2 and s3 have full 2h observation windows
            ("2019-10-27 12:00:00 UTC", "view", 402, 40, None, None, 20.0, 4, "s_tmax"),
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
            ("2019-10-01 13:00:00 UTC", "view", 102, 10, "a.b", "b1", 100.0, 2, "s_tmax"),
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
            # s2 (23:55) has no purchase and < 2h observation before T_max -> right-censored & excluded
            self.assertEqual(summary["initial_cart_sessions"], 2)
            self.assertEqual(summary["censored_sessions_excluded"], 1)
            self.assertEqual(summary["sessions_count"], 1)
            self.assertFalse(summary["has_remove_from_cart"])

            stream_df = pd.read_parquet(out_path).set_index("user_session")
            mem_df = compute_session_features_from_events(pd.read_csv(csv_path)).set_index("user_session")

            self.assertNotIn("s2", stream_df.index)
            self.assertNotIn("s2", mem_df.index)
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

    def test_processed_session_dataset_and_executed_notebook_valid(self) -> None:
        nb_path = NOTEBOOKS_DIR / "04_feature_preparation.ipynb"
        pq_path = CANONICAL_ML_DATASET_PATH

        self.assertTrue(nb_path.is_file(), f"Missing notebook: {nb_path}")
        self.assertTrue(pq_path.is_file(), f"Missing canonical Spark ML dataset: {pq_path}")
        self.assertGreater(pq_path.stat().st_size, 0)

        nb = nbformat.read(nb_path, as_version=4)
        code_cells = [c for c in nb.cells if c.cell_type == "code"]
        self.assertGreater(len(code_cells), 0)
        for idx, cell in enumerate(code_cells):
            self.assertIsNotNone(cell.execution_count, f"Code cell {idx} not executed")
            for output in cell.outputs:
                self.assertNotEqual(output.get("output_type"), "error", f"Error in cell {idx}")

        df = pd.read_parquet(pq_path)
        self.assertEqual(len(df), 573_046)
        self.assertEqual(int(df.isna().sum().sum()), 0)
        self.assertNotIn("remove_from_cart_count", df.columns)
        # Canonical Spark dataset must be pseudonymized (zero raw PII columns)
        self.assertNotIn("user_id", df.columns)
        self.assertNotIn("user_session", df.columns)
        self.assertIn("session_id_hash", df.columns)
        self.assertEqual(int(df["session_id_hash"].nunique(dropna=False)), 573_046)
        self.assertTrue((df["cart_count"] >= 1).all())
        self.assertTrue((df["session_duration"] >= 0.0).all())
        self.assertEqual(set(df["target_purchased"].unique()), {0, 1})

    def test_horizon_2h_and_right_censoring_rules(self) -> None:
        # T_max = 2019-10-31 23:59:59 UTC
        rows = [
            # 1. Purchase at t0 + 30s -> positive
            ("2019-10-10 10:00:00 UTC", "cart", 101, 10, "a", "b", 10.0, 1, "s_30s"),
            ("2019-10-10 10:00:30 UTC", "purchase", 101, 10, "a", "b", 10.0, 1, "s_30s"),
            # 2. Purchase at t0 + 2h exactly (7200s) -> positive
            ("2019-10-10 10:00:00 UTC", "cart", 102, 10, "a", "b", 10.0, 2, "s_exact_2h"),
            ("2019-10-10 12:00:00 UTC", "purchase", 102, 10, "a", "b", 10.0, 2, "s_exact_2h"),
            # 3. Purchase after 2h (t0 + 7201s) with full window -> negative
            ("2019-10-10 10:00:00 UTC", "cart", 103, 10, "a", "b", 10.0, 3, "s_late"),
            ("2019-10-10 12:00:01 UTC", "purchase", 103, 10, "a", "b", 10.0, 3, "s_late"),
            # 4. No purchase with full window -> negative
            ("2019-10-10 10:00:00 UTC", "cart", 104, 10, "a", "b", 10.0, 4, "s_no_full"),
            # 5. No purchase with incomplete window (< 2h before T_max) -> censored and excluded
            ("2019-10-31 23:00:00 UTC", "cart", 105, 10, "a", "b", 10.0, 5, "s_censored"),
            # 6. Purchase within H with incomplete window (< 2h before T_max) -> positive kept
            ("2019-10-31 23:30:00 UTC", "cart", 106, 10, "a", "b", 10.0, 6, "s_inc_pos"),
            ("2019-10-31 23:45:00 UTC", "purchase", 106, 10, "a", "b", 10.0, 6, "s_inc_pos"),
            # 7. Purchase prior to t0 (and simultaneous at t0) -> ignored -> negative
            ("2019-10-10 09:50:00 UTC", "purchase", 107, 10, "a", "b", 10.0, 7, "s_pre"),
            ("2019-10-10 10:00:00 UTC", "cart", 107, 10, "a", "b", 10.0, 7, "s_pre"),
            ("2019-10-10 10:00:00 UTC", "purchase", 107, 10, "a", "b", 10.0, 7, "s_pre"),
            # 8. Multiple purchases: 1st in H (10:05), 2nd after H (13:00) -> positive
            ("2019-10-10 10:00:00 UTC", "cart", 108, 10, "a", "b", 10.0, 8, "s_multi_p"),
            ("2019-10-10 10:05:00 UTC", "purchase", 108, 10, "a", "b", 10.0, 8, "s_multi_p"),
            ("2019-10-10 13:00:00 UTC", "purchase", 108, 10, "a", "b", 10.0, 8, "s_multi_p"),
            # T_max anchor
            ("2019-10-31 23:59:59 UTC", "view", 999, 99, "a", "b", 10.0, 99, "s_tmax"),
        ]
        df = pd.DataFrame(rows, columns=list(EXPECTED_REES46_COLUMNS))
        feats = compute_session_features_from_events(df).set_index("user_session")

        self.assertEqual(int(feats.loc["s_30s", "target_purchased"]), 1)
        self.assertEqual(int(feats.loc["s_exact_2h", "target_purchased"]), 1)
        self.assertEqual(int(feats.loc["s_late", "target_purchased"]), 0)
        self.assertEqual(int(feats.loc["s_no_full", "target_purchased"]), 0)
        self.assertNotIn("s_censored", feats.index)
        self.assertEqual(int(feats.loc["s_inc_pos", "target_purchased"]), 1)
        self.assertEqual(int(feats.loc["s_pre", "target_purchased"]), 0)
        self.assertEqual(int(feats.loc["s_multi_p", "target_purchased"]), 1)

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            csv_path = tmp_path / "horizon.csv"
            out_path = tmp_path / "horizon.parquet"
            df.to_csv(csv_path, index=False)
            summary = build_session_dataset_streaming(csv_path=csv_path, output_path=out_path, chunksize=5)
            self.assertEqual(summary["initial_cart_sessions"], 8)
            self.assertEqual(summary["censored_sessions_excluded"], 1)
            self.assertEqual(summary["sessions_count"], 7)
            stream_df = pd.read_parquet(out_path).set_index("user_session")
            self.assertEqual(stream_df["target_purchased"].to_dict(), feats["target_purchased"].to_dict())

    def test_ticket_a3_constant_features_multi_user_and_split_chronology(self) -> None:
        # Verify constant features are excluded from BASE_MODEL_FEATURES
        for const_col in CONSTANT_FEATURES_AT_T0:
            self.assertNotIn(const_col, BASE_MODEL_FEATURES)

        pq_path = CANONICAL_ML_DATASET_PATH
        df = pd.read_parquet(pq_path)

        # 1. Confirm constant columns at t0
        for const_col in CONSTANT_FEATURES_AT_T0:
            self.assertEqual(int(df[const_col].nunique(dropna=False)), 1)
        for feat_col in BASE_MODEL_FEATURES:
            self.assertGreater(int(df[feat_col].nunique(dropna=False)), 1)

        # 2. Confirm 5 multi-user sessions exist in Parquet and are excluded by prepare_training_dataset
        self.assertEqual(int((df["is_multi_user_session"] == 1).sum()), 5)
        clean_df = prepare_training_dataset(df)
        self.assertEqual(int((clean_df["is_multi_user_session"] == 1).sum()), 0)
        self.assertNotIn("right_censor_margin", set(clean_df["temporal_split"].unique()))
        # 573,046 - 10,675 (right_censor_margin) - 5 (multi-user in train/val/test) = 562,366
        self.assertEqual(len(clean_df), 562_366)

        # 3. Verify strict chronological separation and zero Oct 31 sessions in test
        train_max = df.loc[df["temporal_split"] == "train", "t0_first_cart_time"].max()
        val_min = df.loc[df["temporal_split"] == "validation", "t0_first_cart_time"].min()
        val_max = df.loc[df["temporal_split"] == "validation", "t0_first_cart_time"].max()
        test_min = df.loc[df["temporal_split"] == "test", "t0_first_cart_time"].min()
        test_max = df.loc[df["temporal_split"] == "test", "t0_first_cart_time"].max()
        margin_min = df.loc[df["temporal_split"] == "right_censor_margin", "t0_first_cart_time"].min()

        self.assertLess(train_max, val_min)
        self.assertLess(val_max, test_min)
        self.assertLess(test_max, margin_min)
        self.assertLess(test_max, pd.Timestamp("2019-10-31 00:00:00", tz="UTC"))

    def test_microsecond_datetime_unit_pandas3_compatibility(self) -> None:
        """Regression guard (ACT-A06): datetime64[us, UTC] must yield identical ns horizon logic."""
        rows = [
            ("2019-10-10 10:00:00 UTC", "view", 101, 10, "a", "b", 100.0, 1, "s_conv"),
            ("2019-10-10 10:05:00 UTC", "cart", 101, 10, "a", "b", 100.0, 1, "s_conv"),
            ("2019-10-10 10:10:00 UTC", "purchase", 101, 10, "a", "b", 100.0, 1, "s_conv"),
            ("2019-10-10 10:05:00 UTC", "cart", 102, 10, "a", "b", 50.0, 2, "s_aband"),
            ("2019-10-10 13:00:00 UTC", "view", 103, 10, "a", "b", 20.0, 3, "s_tmax"),
        ]
        df = pd.DataFrame(rows, columns=list(EXPECTED_REES46_COLUMNS))
        df["event_time"] = pd.to_datetime(df["event_time"], utc=True).dt.as_unit("us")
        self.assertEqual(str(df["event_time"].dtype), "datetime64[us, UTC]")

        feats = compute_session_features_from_events(df).set_index("user_session")
        # Both positive (s_conv) and negative (s_aband) must survive (not falsely right-censored)
        self.assertEqual(set(feats.index), {"s_conv", "s_aband"})
        self.assertEqual(int(feats.loc["s_conv", "target_purchased"]), 1)
        self.assertEqual(int(feats.loc["s_aband", "target_purchased"]), 0)
        self.assertAlmostEqual(float(feats.loc["s_conv", "session_duration"]), 300.0)
        self.assertEqual(pd.Timestamp(feats.loc["s_conv", "t0_first_cart_time"]).year, 2019)
        self.assertEqual(feats.loc["s_conv", "temporal_split"], "train")


if __name__ == "__main__":
    unittest.main(verbosity=2)
