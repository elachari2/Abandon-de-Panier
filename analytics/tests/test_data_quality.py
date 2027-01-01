"""Unit tests for reusable REES46 data quality checks on small synthetic data (Ticket 5)."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from analytics.src.data_quality import (
    check_data_inconsistencies,
    check_event_time_validity,
    check_event_types,
    check_exact_duplicates,
    check_invalid_product_ids,
    check_missing_user_ids,
    check_missing_user_sessions,
    check_missing_values,
    check_price_validity,
    run_data_quality_audit,
)
from analytics.src.dataset_config import EXPECTED_REES46_COLUMNS, REPORTS_DIR


class TestDataQualityChecks(unittest.TestCase):
    """Test all 10 data quality checks using small fictitious datasets."""

    def test_missing_and_empty_string_detection(self) -> None:
        df = pd.DataFrame(
            {
                "event_time": ["2019-10-01 00:00:00 UTC", None],
                "brand": ["samsung", "   "],
                "price": [10.0, 20.0],
            }
        )
        res = check_missing_values(df)
        self.assertEqual(res["event_time"], {"null_count": 1, "empty_string_count": 0})
        self.assertEqual(res["brand"], {"null_count": 0, "empty_string_count": 1})
        self.assertEqual(res["price"], {"null_count": 0, "empty_string_count": 0})

    def test_exact_duplicates_full_and_key(self) -> None:
        df = pd.DataFrame(
            [
                ("2019-10-01 00:00:00 UTC", "view", 1, 10, "c.a", "b", 10.0, 100, "s1"),
                ("2019-10-01 00:00:00 UTC", "view", 1, 10, "c.a", "b", 10.0, 100, "s1"),
                ("2019-10-01 00:00:00 UTC", "view", 1, 10, "c.a", "b", 12.0, 100, "s1"),
            ],
            columns=list(EXPECTED_REES46_COLUMNS),
        )
        res = check_exact_duplicates(df)
        self.assertEqual(res["full_row_duplicates"], 1)
        self.assertEqual(res["event_key_duplicates"], 2)

    def test_user_session_and_product_id_checks(self) -> None:
        valid_uuid = "11111111-1111-1111-1111-111111111111"
        df = pd.DataFrame(
            {
                "user_id": pd.Series([10, 0, -5, pd.NA], dtype="Int64"),
                "user_session": [valid_uuid, None, " ", "not-uuid"],
                "product_id": pd.Series([100, -1, pd.NA, 200], dtype="Int64"),
                "category_id": pd.Series([1, 0, 2, pd.NA], dtype="Int64"),
            }
        )
        self.assertEqual(check_missing_user_ids(df), {"missing_count": 1, "non_positive_count": 2})
        self.assertEqual(
            check_missing_user_sessions(df),
            {"missing_count": 1, "empty_count": 1, "non_uuid_count": 2},
        )
        self.assertEqual(
            check_invalid_product_ids(df),
            {
                "missing_product_id": 1,
                "non_positive_product_id": 1,
                "missing_category_id": 1,
                "non_positive_category_id": 1,
            },
        )

    def test_event_time_format_bounds_and_chronology(self) -> None:
        df = pd.DataFrame(
            {
                "event_time": [
                    "2019-10-02 10:00:00 UTC",
                    "2019-10-02 09:59:00 UTC",  # chronology inversion
                    "2019-11-01 00:00:00 UTC",  # out of October range
                    "bad-date",
                    None,
                ]
            }
        )
        res = check_event_time_validity(
            df,
            expected_start="2019-10-01 00:00:00 UTC",
            expected_end="2019-10-31 23:59:59 UTC",
            prev_valid_timestamp=pd.Timestamp("2019-10-02 11:00:00 UTC"),
        )
        self.assertEqual(res["missing_count"], 1)
        self.assertEqual(res["invalid_format_count"], 1)
        self.assertEqual(res["out_of_range_count"], 1)
        # 2 inversions: 10:00 < prev 11:00 AND 09:59 < 10:00
        self.assertEqual(res["chronology_inversions"], 2)

    def test_price_and_event_type_checks(self) -> None:
        df = pd.DataFrame(
            {
                "price": [10.5, 0.0, -3.0, math.inf, None],
                "event_type": ["view", "cart", "purchase", "remove_from_cart", None],
            }
        )
        p_res = check_price_validity(df)
        self.assertEqual(
            p_res,
            {
                "missing_count": 1,
                "non_finite_count": 1,
                "negative_count": 1,
                "zero_count": 1,
                "positive_count": 1,
            },
        )
        e_res = check_event_types(df)
        self.assertEqual(e_res["missing_count"], 1)
        self.assertEqual(e_res["known_counts"], {"view": 1, "cart": 1, "purchase": 1})
        self.assertEqual(e_res["unknown_counts"], {"remove_from_cart": 1})

    def test_inconsistencies_detection(self) -> None:
        df = pd.DataFrame(
            {
                "event_type": ["purchase", "view", "view"],
                "price": [0.0, 50.0, 50.0],
                "product_id": pd.Series([1, 1, 2], dtype="Int64"),
                "category_id": pd.Series([10, 11, pd.NA], dtype="Int64"),
                "category_code": ["a.b", None, "c.d"],
                "brand": ["b1", "b2", None],
                "user_session": ["s1", "s1", "s2"],
                "user_id": pd.Series([100, 101, 102], dtype="Int64"),
            }
        )
        res = check_data_inconsistencies(df)
        self.assertEqual(res["purchase_with_zero_price"], 1)
        self.assertEqual(res["category_code_without_category_id"], 1)
        self.assertEqual(res["category_id_without_category_code"], 1)
        self.assertEqual(res["sessions_with_multiple_users"], 1)
        self.assertEqual(res["products_with_multiple_categories"], 1)
        self.assertEqual(res["products_with_multiple_brands"], 1)

    def test_streaming_audit_cross_chunk_duplicates_and_conflicts(self) -> None:
        u1 = "11111111-1111-1111-1111-111111111111"
        u2 = "22222222-2222-2222-2222-222222222222"
        rows = [
            f"2019-10-01 10:00:00 UTC,view,101,10,electronics.phone,acme,100.0,1,{u1}",
            f"2019-10-01 10:05:00 UTC,purchase,101,10,electronics.phone,acme,0.0,1,{u1}",
            # Cross-chunk exact duplicate of row 0 + session u1 assigned to user 2 + product 101 with brand other
            f"2019-10-01 10:00:00 UTC,view,101,10,electronics.phone,acme,100.0,1,{u1}",
            f"2019-10-01 09:50:00 UTC,bogus,101,11,,other,-1.0,2,{u2}",
            f"2019-10-01 10:10:00 UTC,view,102,12,,,10.0,2,{u1}",
        ]
        with tempfile.TemporaryDirectory() as tmp_dir:
            csv_path = Path(tmp_dir) / "audit.csv"
            csv_path.write_text(
                ",".join(EXPECTED_REES46_COLUMNS) + "\n" + "\n".join(rows) + "\n",
                encoding="utf-8",
            )
            audit = run_data_quality_audit(
                csv_path=csv_path,
                chunksize=2,
                check_global_duplicates=True,
            )

            self.assertEqual(audit["total_rows"], 5)
            self.assertEqual(audit["chunks_processed"], 3)
            # Cross-chunk duplicate: 0 inside any 2-row chunk, 1 globally!
            self.assertEqual(audit["duplicates"]["intra_chunk_full_row_duplicates"], 0)
            self.assertEqual(audit["duplicates"]["global_full_row_duplicates"], 1)
            self.assertEqual(audit["event_types"]["unknown_counts"], {"bogus": 1})
            self.assertEqual(audit["price"]["negative_count"], 1)
            self.assertEqual(audit["price"]["zero_count"], 1)
            # 2 inversions: 10:05 -> 10:00 (across chunk boundary) and 10:00 -> 09:50
            self.assertEqual(audit["event_time"]["chronology_inversions"], 2)
            self.assertEqual(audit["inconsistencies"]["purchase_with_zero_price"], 1)
            self.assertEqual(audit["inconsistencies"]["sessions_with_multiple_users"], 1)
            self.assertEqual(audit["inconsistencies"]["products_with_multiple_categories"], 1)
            self.assertEqual(audit["inconsistencies"]["products_with_multiple_brands"], 1)

    def test_data_quality_report_exists_and_non_empty(self) -> None:
        report = REPORTS_DIR / "data_quality_report.md"
        self.assertTrue(report.is_file(), f"Missing report: {report}")
        self.assertGreater(report.stat().st_size, 0)

    def test_event_time_validity_microsecond_unit_pandas3_compatibility(self) -> None:
        """Regression guard (ACT-A06): datetime64[us, UTC] vs prev_valid_timestamp ns comparison."""
        df = pd.DataFrame(
            {
                "event_time": pd.to_datetime(
                    [
                        "2019-10-02 10:00:00 UTC",
                        "2019-10-02 10:05:00 UTC",
                    ],
                    utc=True,
                ).as_unit("us")
            }
        )
        prev_ts = pd.Timestamp("2019-10-02 09:59:00 UTC").as_unit("ns")
        res = check_event_time_validity(
            df,
            expected_start="2019-10-01 00:00:00 UTC",
            expected_end="2019-10-31 23:59:59 UTC",
            prev_valid_timestamp=prev_ts,
        )
        self.assertEqual(res["chronology_inversions"], 0)
        self.assertEqual(res["out_of_range_count"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
