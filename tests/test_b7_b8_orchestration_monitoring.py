"""Unit tests for Airflow DAG (B7) and Superset/Grafana specs (B8)."""

from __future__ import annotations

import json
import unittest
from pathlib import Path

from orchestration.dags.panier_abandon_dag import DAG_CONFIG, DEFAULT_ARGS


class TestB7B8OrchestrationMonitoring(unittest.TestCase):
    """Validate Airflow DAG configuration and Superset/Grafana dashboard definitions."""

    def test_airflow_dag_config(self) -> None:
        self.assertEqual(DAG_CONFIG["dag_id"], "panier_abandon_batch_pipeline")
        self.assertGreaterEqual(DEFAULT_ARGS["retries"], 1)
        self.assertFalse(DAG_CONFIG["catchup"])

    def test_superset_and_grafana_specs_valid_json_and_separated(self) -> None:
        superset_path = Path("monitoring/superset/superset_dashboard_spec.json")
        grafana_path = Path("monitoring/grafana/grafana_technical_dashboard.json")
        prom_path = Path("monitoring/prometheus/prometheus.yml")

        self.assertTrue(superset_path.is_file())
        self.assertTrue(grafana_path.is_file())
        self.assertTrue(prom_path.is_file())

        superset = json.loads(superset_path.read_text(encoding="utf-8"))
        grafana = json.loads(grafana_path.read_text(encoding="utf-8"))

        self.assertGreaterEqual(len(superset["charts"]), 4)
        self.assertGreaterEqual(len(grafana["panels"]), 5)
        # Ensure business KPIs are in Superset and technical metrics in Grafana
        self.assertIn("Business KPIs", superset["dashboard_title"])
        self.assertIn("Technical Observability", grafana["title"])


if __name__ == "__main__":
    unittest.main()
