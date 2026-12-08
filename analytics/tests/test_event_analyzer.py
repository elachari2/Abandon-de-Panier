"""Unit tests for streaming e-commerce event analysis (Ticket 3)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import nbformat

from analytics.src.dataset_config import EXPECTED_REES46_COLUMNS, NOTEBOOKS_DIR, REPORTS_DIR
from analytics.src.event_analyzer import analyze_rees46_events


class TestEventAnalyzer(unittest.TestCase):
    """Validate event counts, missing event types, temporal aggregations, and session/user funnels."""

    def test_analyze_events_across_chunks_with_cross_chunk_session(self) -> None:
        # Session s1 spans chunk 1 (view) and chunk 2 (cart + purchase)
        # Session s2 has view + cart only (abandoned cart)
        # Session s3 has view only
        # User u1 owns s1 and s3 -> user u1 has view+cart+purchase across sessions
        # User u2 owns s2 -> user u2 has view+cart without purchase
        rows = [
            "2019-10-01 10:00:00 UTC,view,101,10,electronics.phone,brandA,100.0,1,s1",
            "2019-10-01 10:05:00 UTC,view,102,20,,brandB,50.0,2,s2",
            "2019-10-01 10:06:00 UTC,cart,102,20,,brandB,50.0,2,s2",
            "2019-10-01 11:00:00 UTC,cart,101,10,electronics.phone,brandA,100.0,1,s1",
            "2019-10-01 11:02:00 UTC,purchase,101,10,electronics.phone,brandA,100.0,1,s1",
            "2019-10-02 15:00:00 UTC,view,101,10,electronics.phone,brandA,100.0,1,s3",
        ]
        with tempfile.TemporaryDirectory() as tmp_dir:
            csv_path = Path(tmp_dir) / "events.csv"
            csv_path.write_text(
                ",".join(EXPECTED_REES46_COLUMNS) + "\n" + "\n".join(rows) + "\n",
                encoding="utf-8",
            )
            res = analyze_rees46_events(csv_path=csv_path, chunksize=3, top_n_products=5, top_n_dimensions=5)

            self.assertEqual(res["total_events"], 6)
            self.assertEqual(res["chunks_processed"], 2)

            dist_map = {d["event_type"]: d for d in res["event_type_distribution"]}
            self.assertEqual(dist_map["view"]["count"], 3)
            self.assertEqual(dist_map["cart"]["count"], 2)
            self.assertEqual(dist_map["purchase"]["count"], 1)
            self.assertEqual(dist_map["remove_from_cart"]["count"], 0)
            self.assertFalse(dist_map["remove_from_cart"]["present"])

            # Distinct sessions: s1 (view+cart+purchase=7), s2 (view+cart=3), s3 (view=1)
            sf = res["funnel_by_session"]
            self.assertEqual(sf["total_distinct"], 3)
            self.assertEqual(sf["entities_with_view"], 3)
            self.assertEqual(sf["entities_with_cart"], 2)
            self.assertEqual(sf["entities_with_purchase"], 1)
            self.assertEqual(sf["entities_with_cart_without_purchase"], 1)
            self.assertAlmostEqual(sf["rates_pct"]["cart_to_purchase_conditional_on_cart"], 50.0)
            self.assertAlmostEqual(sf["rates_pct"]["preliminary_cart_abandonment_conditional_on_cart"], 50.0)

            # Distinct users: u1 (view+cart+purchase), u2 (view+cart)
            uf = res["funnel_by_user"]
            self.assertEqual(uf["total_distinct"], 2)
            self.assertEqual(uf["entities_with_purchase"], 1)
            self.assertEqual(uf["entities_with_cart_without_purchase"], 1)

            # Temporal check: 2 days (2019-10-01: 5 events, 2019-10-02: 1 event)
            daily = {d["key"]: d["total_events"] for d in res["temporal"]["daily"]}
            self.assertEqual(daily, {"2019-10-01": 5, "2019-10-02": 1})

            # Top product viewed & purchased is 101
            self.assertEqual(res["top_products"]["most_viewed"][0]["product_id"], 101)
            self.assertEqual(res["top_products"]["most_purchased"][0]["product_id"], 101)

    def test_event_analysis_notebook_executed_and_report_present(self) -> None:
        nb_path = NOTEBOOKS_DIR / "02_event_analysis.ipynb"
        report_path = REPORTS_DIR / "event_analysis.md"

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
                if "image/png" in output.get("data", {}):
                    image_outputs += 1

        self.assertGreaterEqual(image_outputs, 5, "Expected at least 5 embedded charts in notebook")


if __name__ == "__main__":
    unittest.main(verbosity=2)
