"""Unit tests for chunked dataset profiling (Ticket 2)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import nbformat
import numpy as np

from analytics.src.dataset_config import (
    EXPECTED_REES46_COLUMNS,
    NOTEBOOKS_DIR,
    REPORTS_DIR,
)
from analytics.src.dataset_profiler import (
    RunningStats,
    load_sample_rows,
    profile_rees46_csv,
)


class TestDatasetProfiler(unittest.TestCase):
    """Validate chunked profiling metrics, anomalies, and partial vs complete separation."""

    def test_running_stats_matches_full_numpy_array(self) -> None:
        arr = np.array([10.5, 20.0, 35.25, 0.0, 99.9, 12.1, 44.4], dtype=np.float64)
        rs = RunningStats()
        rs.update_array(arr[:3])
        rs.update_array(arr[3:5])
        rs.update_array(arr[5:])

        self.assertEqual(rs.count, len(arr))
        self.assertAlmostEqual(rs.min_val, float(np.min(arr)))
        self.assertAlmostEqual(rs.max_val, float(np.max(arr)))
        self.assertAlmostEqual(rs.mean, float(np.mean(arr)), places=6)
        self.assertAlmostEqual(rs.std, float(np.std(arr, ddof=1)), places=6)

    def test_profile_rees46_csv_across_multiple_chunks(self) -> None:
        rows = [
            "2019-10-01 00:00:00 UTC,view,101,201,electronics.phone,acme,100.00,1,aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "2019-10-01 00:00:00 UTC,view,101,201,electronics.phone,acme,100.00,1,aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "2019-10-02 12:30:00 UTC,cart,102,202,,,0.00,2,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            "bad-timestamp,purchase,103,203,appliances.oven,brandy,-5.00,3,not-a-uuid",
        ]
        with tempfile.TemporaryDirectory() as tmp_dir:
            csv_path = Path(tmp_dir) / "synthetic.csv"
            csv_path.write_text(
                ",".join(EXPECTED_REES46_COLUMNS) + "\n" + "\n".join(rows) + "\n",
                encoding="utf-8",
            )

            preview = load_sample_rows(csv_path=csv_path, nrows=2)
            self.assertEqual(len(preview), 2)

            profile = profile_rees46_csv(
                csv_path=csv_path,
                chunksize=2,
                max_chunks=None,
                sample_rows_for_partial_checks=3,
            )

            complete = profile["complete_metrics"]
            partial = profile["partial_metrics"]

            self.assertTrue(profile["file_metadata"]["is_complete_dataset"])
            self.assertEqual(complete["total_rows"], 4)
            self.assertEqual(complete["missing_values"]["category_code"]["count"], 1)
            self.assertEqual(complete["missing_values"]["brand"]["count"], 1)
            self.assertEqual(complete["event_type_distribution"], {"view": 2, "cart": 1, "purchase": 1})
            self.assertEqual(complete["period"]["min_event_time_utc"], "2019-10-01T00:00:00+00:00")
            self.assertEqual(complete["period"]["max_event_time_utc"], "2019-10-02T12:30:00+00:00")
            self.assertEqual(complete["period"]["invalid_format_count"], 1)
            self.assertEqual(complete["period"]["invalid_parse_count"], 1)
            self.assertEqual(complete["price_statistics"]["negative_count"], 1)
            self.assertEqual(complete["price_statistics"]["zero_count"], 1)
            self.assertEqual(complete["price_statistics"]["positive_count"], 2)
            self.assertEqual(complete["anomalies"]["non_uuid_user_session"], 1)
            self.assertEqual(partial["intra_chunk_exact_duplicates_sum"], 1)
            self.assertEqual(partial["initial_sample"]["sample_rows"], 3)

    def test_exploration_notebook_executed_and_profile_report_present(self) -> None:
        nb_path = NOTEBOOKS_DIR / "01_dataset_exploration.ipynb"
        report_path = REPORTS_DIR / "dataset_profile.md"

        self.assertTrue(nb_path.is_file(), f"Missing notebook: {nb_path}")
        self.assertTrue(report_path.is_file(), f"Missing report: {report_path}")
        self.assertGreater(report_path.stat().st_size, 0)

        nb = nbformat.read(nb_path, as_version=4)
        code_cells = [c for c in nb.cells if c.cell_type == "code"]
        self.assertGreater(len(code_cells), 0)

        image_outputs = 0
        for idx, cell in enumerate(code_cells):
            self.assertIsNotNone(cell.execution_count, f"Code cell {idx} was not executed")
            for output in cell.outputs:
                self.assertNotEqual(output.get("output_type"), "error", f"Error in cell {idx}: {output}")
                data = output.get("data", {})
                if "image/png" in data:
                    image_outputs += 1

        self.assertGreaterEqual(image_outputs, 3, "Expected at least 3 embedded charts in notebook")


if __name__ == "__main__":
    unittest.main(verbosity=2)
