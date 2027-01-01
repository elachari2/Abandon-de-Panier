"""Unit tests for cart -> purchase delay analysis and horizon H calibration (Ticket A1)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import pandas as pd

from analytics.src.cart_purchase_delay import (
    DelayAnalysisConfig,
    analyze_cart_purchase_delays_streaming,
    compute_cart_purchase_delays_from_events,
)


class TestCartPurchaseDelay(unittest.TestCase):
    """Covers all edge cases required for cart -> purchase delay computation."""

    def test_purchase_after_cart(self) -> None:
        df = pd.DataFrame(
            [
                {"event_time": "2019-10-10 10:00:00 UTC", "event_type": "view", "user_id": 1, "user_session": "s1"},
                {"event_time": "2019-10-10 10:02:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s1"},
                {"event_time": "2019-10-10 10:07:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s1"},
            ]
        )
        sessions_df, summary = compute_cart_purchase_delays_from_events(df)
        self.assertEqual(len(sessions_df), 1)
        self.assertTrue(bool(sessions_df.loc[0, "has_post_cart_purchase"]))
        self.assertAlmostEqual(float(sessions_df.loc[0, "delta_t_seconds"]), 300.0)
        self.assertEqual(summary["sessions_with_post_cart_purchase"], 1)

    def test_purchase_before_cart_excluded(self) -> None:
        df = pd.DataFrame(
            [
                {"event_time": "2019-10-10 09:55:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s_pre"},
                {"event_time": "2019-10-10 10:00:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s_pre"},
            ]
        )
        sessions_df, summary = compute_cart_purchase_delays_from_events(df)
        self.assertEqual(len(sessions_df), 1)
        self.assertFalse(bool(sessions_df.loc[0, "has_post_cart_purchase"]))
        self.assertTrue(bool(sessions_df.loc[0, "has_pre_cart_purchase"]))
        self.assertTrue(pd.isna(sessions_df.loc[0, "delta_t_seconds"]))
        self.assertEqual(summary["sessions_with_pre_cart_purchase_only"], 1)

    def test_multiple_carts_uses_first_cart_as_t0(self) -> None:
        df = pd.DataFrame(
            [
                {"event_time": "2019-10-10 10:00:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s_mc"},
                {"event_time": "2019-10-10 10:04:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s_mc"},
                {"event_time": "2019-10-10 10:10:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s_mc"},
            ]
        )
        sessions_df, _ = compute_cart_purchase_delays_from_events(df)
        self.assertAlmostEqual(float(sessions_df.loc[0, "delta_t_seconds"]), 600.0)

    def test_multiple_purchases_uses_first_post_cart_purchase(self) -> None:
        df = pd.DataFrame(
            [
                {"event_time": "2019-10-10 09:50:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s_mp"},
                {"event_time": "2019-10-10 10:00:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s_mp"},
                {"event_time": "2019-10-10 10:03:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s_mp"},
                {"event_time": "2019-10-10 10:20:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s_mp"},
            ]
        )
        sessions_df, summary = compute_cart_purchase_delays_from_events(df)
        self.assertEqual(len(sessions_df), 1)
        self.assertAlmostEqual(float(sessions_df.loc[0, "delta_t_seconds"]), 180.0)
        self.assertEqual(summary["sessions_with_post_cart_purchase"], 1)

    def test_no_purchase(self) -> None:
        df = pd.DataFrame(
            [
                {"event_time": "2019-10-10 10:00:00 UTC", "event_type": "view", "user_id": 1, "user_session": "s_no"},
                {"event_time": "2019-10-10 10:01:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s_no"},
            ]
        )
        sessions_df, summary = compute_cart_purchase_delays_from_events(df)
        self.assertFalse(bool(sessions_df.loc[0, "has_post_cart_purchase"]))
        self.assertTrue(pd.isna(sessions_df.loc[0, "delta_t_seconds"]))
        self.assertEqual(summary["sessions_without_post_cart_purchase"], 1)

    def test_right_censored_session_tracking(self) -> None:
        df = pd.DataFrame(
            [
                # Observed for 2 hours (T_max = 12:00)
                {"event_time": "2019-10-31 10:00:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s_early"},
                {"event_time": "2019-10-31 10:05:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s_early"},
                # Observed for only 10 minutes before T_max (12:00) -> right-censored for H >= 15m
                {"event_time": "2019-10-31 11:50:00 UTC", "event_type": "cart", "user_id": 2, "user_session": "s_late"},
                {"event_time": "2019-10-31 12:00:00 UTC", "event_type": "view", "user_id": 3, "user_session": "s_other"},
            ]
        )
        _, summary = compute_cart_purchase_delays_from_events(
            df,
            horizons=(("5m", 300), ("1h", 3600)),
        )
        h_5m = summary["horizon_comparison"][0]
        h_1h = summary["horizon_comparison"][1]
        self.assertEqual(h_5m["sufficiently_observed_sessions"], 2)
        self.assertEqual(h_5m["right_censored_unconverted_sessions"], 0)
        self.assertEqual(h_1h["sufficiently_observed_sessions"], 1)
        self.assertEqual(h_1h["right_censored_unconverted_sessions"], 1)

    def test_shared_session_multiple_users(self) -> None:
        df = pd.DataFrame(
            [
                {"event_time": "2019-10-10 10:00:00 UTC", "event_type": "cart", "user_id": 101, "user_session": "s_shared"},
                {"event_time": "2019-10-10 10:05:00 UTC", "event_type": "purchase", "user_id": 202, "user_session": "s_shared"},
            ]
        )
        sessions_df, summary = compute_cart_purchase_delays_from_events(df)
        self.assertTrue(bool(sessions_df.loc[0, "is_multi_user_session"]))
        self.assertTrue(bool(sessions_df.loc[0, "purchase_different_user_than_cart"]))
        self.assertEqual(summary["multi_user_cart_sessions"], 1)

    def test_invalid_timestamp_ignored_safely(self) -> None:
        df = pd.DataFrame(
            [
                {"event_time": "NOT_A_DATE", "event_type": "cart", "user_id": 1, "user_session": "s_bad"},
                {"event_time": "2019-10-10 10:00:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s_good"},
                {"event_time": "2019-10-10 10:02:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s_good"},
            ]
        )
        sessions_df, summary = compute_cart_purchase_delays_from_events(df)
        self.assertEqual(len(sessions_df), 1)
        self.assertEqual(sessions_df.loc[0, "user_session"], "s_good")
        self.assertEqual(summary["metadata"]["invalid_timestamp_rows"], 1)

    def test_streaming_matches_in_memory(self) -> None:
        df = pd.DataFrame(
            [
                {"event_time": "2019-10-10 10:00:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s1"},
                {"event_time": "2019-10-10 10:02:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s1"},
                {"event_time": "2019-10-10 10:05:00 UTC", "event_type": "cart", "user_id": 2, "user_session": "s2"},
                {"event_time": "BAD_TS", "event_type": "cart", "user_id": 3, "user_session": "s3"},
            ]
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = Path(tmpdir) / "sample.csv"
            parquet_path = Path(tmpdir) / "delays.parquet"
            df.to_csv(csv_path, index=False)

            summary = analyze_cart_purchase_delays_streaming(
                csv_path=csv_path,
                config=DelayAnalysisConfig(chunksize=2),
                output_parquet_path=parquet_path,
            )
            self.assertEqual(summary["total_cart_sessions"], 2)
            self.assertEqual(summary["sessions_with_post_cart_purchase"], 1)
            self.assertEqual(summary["sessions_without_post_cart_purchase"], 1)
            self.assertEqual(summary["metadata"]["invalid_timestamp_rows"], 1)
            self.assertTrue(parquet_path.is_file())

    def test_microsecond_datetime_unit_pandas3_compatibility(self) -> None:
        """Regression guard (ACT-A06): datetime64[us, UTC] must compute exact second delays."""
        df = pd.DataFrame(
            [
                {"event_time": "2019-10-10 10:00:00 UTC", "event_type": "view", "user_id": 1, "user_session": "s1"},
                {"event_time": "2019-10-10 10:02:00 UTC", "event_type": "cart", "user_id": 1, "user_session": "s1"},
                {"event_time": "2019-10-10 10:07:00 UTC", "event_type": "purchase", "user_id": 1, "user_session": "s1"},
            ]
        )
        df["event_time"] = pd.to_datetime(df["event_time"], utc=True).dt.as_unit("us")
        self.assertEqual(str(df["event_time"].dtype), "datetime64[us, UTC]")

        sessions_df, summary = compute_cart_purchase_delays_from_events(df)
        self.assertEqual(len(sessions_df), 1)
        self.assertAlmostEqual(float(sessions_df.loc[0, "delta_t_seconds"]), 300.0)
        self.assertTrue(summary["t_max_utc"].startswith("2019-10-10"))


if __name__ == "__main__":
    unittest.main()
