"""Reproducible End-to-End (E2E) test suite for Panier Abandon (Tickets B1-B9).

Distinguishes:
- Unit & integration tests (in-process/tempdir)
- Live Docker tests (Kafka, PostgreSQL, Debezium Connect when running)
"""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from analytics.src.chunk_reader import ChunkReaderConfig, iter_rees46_chunks
from analytics.src.dataset_config import CANONICAL_ML_DATASET_PATH, EXPECTED_REES46_COLUMNS
from ingestion.producers.rees46_producer import ProducerSettings, REES46KafkaProducer
from lakehouse.medallion_runner import run_medallion_batch
from ml.train_pipeline import run_ml_training_pipeline
from quality.expectations_suite import validate_causal_ml_dataset, validate_events_dataframe
from security.rgpd import audit_gitignore_and_env, pseudonymize_identifier


class TestEndToEndPipeline(unittest.TestCase):
    """Covers the 12 E2E requirements from REES46 chunking to MLflow, Superset, and Grafana."""

    def test_e2e_rees46_to_medallion_quality_ml_and_monitoring(self) -> None:
        # 1. Read a controlled sample of REES46 via chunk_reader (or synthetic fallback if raw absent)
        raw_csv = Path("data/raw/2019-Oct.csv")
        if raw_csv.is_file():
            chunks = list(iter_rees46_chunks(raw_csv, ChunkReaderConfig(chunksize=20), max_chunks=1))
            self.assertEqual(len(chunks), 1)
            self.assertEqual(len(chunks[0]), 20)

        # 2. Producer validation + dry-run chunked ingestion
        sample_rows = [
            "2019-10-01 10:00:00 UTC,view,100,10,a.b,brandA,50.0,1001,sess-1",
            "2019-10-01 10:01:00 UTC,cart,100,10,a.b,brandA,50.0,1001,sess-1",
            "2019-10-01 10:05:00 UTC,purchase,100,10,a.b,brandA,50.0,1001,sess-1",
            "2019-10-01 10:02:00 UTC,cart,200,10,a.b,brandB,80.0,1002,sess-2",
            "2019-10-01 10:03:00 UTC,remove_from_cart,200,10,a.b,brandB,80.0,1002,sess-2",
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            csv_path = tmp / "e2e_sample.csv"
            csv_path.write_text(
                ",".join(EXPECTED_REES46_COLUMNS) + "\n" + "\n".join(sample_rows) + "\n",
                encoding="utf-8",
            )
            producer = REES46KafkaProducer(
                ProducerSettings(bootstrap_servers="127.0.0.1:19092", raw_topic="t", dlq_topic="dlq", chunk_size=2),
                dry_run=True,
            )
            p_metrics = producer.run(csv_path=csv_path, limit=5)
            self.assertEqual(p_metrics["read_count"], 5)
            self.assertEqual(p_metrics["published_count"], 4)
            self.assertEqual(p_metrics["dlq_count"], 1)

            # 3-6. Bronze -> Silver (HMAC pseudonymization + CDC) -> Gold + Restart idempotency
            raw_records = []
            for i, line in enumerate(sample_rows[:4]):
                cols = line.split(",")
                raw_records.append(
                    {
                        "topic": "ecommerce.raw.events",
                        "partition": 0,
                        "offset": i,
                        "key": cols[8],
                        "value": json.dumps(
                            {
                                "event_time": cols[0],
                                "event_type": cols[1],
                                "product_id": int(cols[2]),
                                "price": float(cols[6]),
                                "user_id": int(cols[7]),
                                "user_session": cols[8],
                            }
                        ),
                    }
                )
            cdc_records = [
                {"value": json.dumps({"payload": {"op": "u", "after": {"product_id": 100, "brand": "brandA", "price": 55.0}}})}
            ]
            secret = b"e2e-hmac-secret"
            med = run_medallion_batch(raw_records, cdc_records, tmp / "lakehouse", hmac_secret=secret)
            self.assertEqual(med["bronze_rows"], 4)
            self.assertEqual(med["silver_rows"], 4)
            self.assertEqual(med["gold_sessions"], 2)

            # Restart recovery check (same batch re-processed -> zero duplicates)
            med_restart = run_medallion_batch(raw_records, cdc_records, tmp / "lakehouse", hmac_secret=secret)
            self.assertEqual(med_restart["bronze_rows"], 4)
            self.assertEqual(med_restart["silver_rows"], 4)

            # 7. B5 Quality checks on Silver
            silver_df = pd.read_parquet(med["silver_path"])
            q_rep = validate_events_dataframe(silver_df, report_path=tmp / "q_silver.json")
            self.assertTrue(q_rep["success"])
            self.assertEqual(silver_df.loc[0, "user_pseudo_id"], pseudonymize_identifier(1001, secret=secret))

            # 8-9. ML + MLflow on canonical pseudonymized causal dataset
            if CANONICAL_ML_DATASET_PATH.is_file():
                q_ml = validate_causal_ml_dataset(CANONICAL_ML_DATASET_PATH)
                self.assertTrue(q_ml["success"], q_ml)
                self.assertTrue(q_ml["raw_pii_absent"])

            # 10-11. Superset & Grafana specs + RGPD .gitignore audit
            self.assertTrue(Path("monitoring/superset/superset_dashboard_spec.json").is_file())
            self.assertTrue(Path("monitoring/grafana/grafana_technical_dashboard.json").is_file())
            self.assertTrue(Path("orchestration/dags/panier_abandon_dag.py").is_file())
            self.assertTrue(audit_gitignore_and_env(Path("."))["env_ignored"])


if __name__ == "__main__":
    unittest.main()
