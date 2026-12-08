"""Verification tests for Ticket 6 ML problem definition deliverables."""

from __future__ import annotations

import unittest

from analytics.src.dataset_config import REPORTS_DIR


class TestMLProblemDefinition(unittest.TestCase):
    """Verify the ML problem definition document exists and covers required topics."""

    def test_ml_problem_definition_report_exists_and_complete(self) -> None:
        report = REPORTS_DIR / "ml_problem_definition.md"
        self.assertTrue(report.is_file(), f"Missing report: {report}")
        content = report.read_text(encoding="utf-8")
        self.assertGreater(len(content), 1500)

        required_terms = (
            "user_session",
            "Classe `1`",
            "Classe `0`",
            "data leakage",
            "Train",
            "Validation",
            "Test",
            "fenêtre d'observation",
            "Décisions métier",
        )
        for term in required_terms:
            self.assertIn(term, content, f"Expected section/term missing: {term}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
