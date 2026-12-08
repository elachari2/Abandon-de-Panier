"""Tests for the chunked CSV reader configuration (without full-dataset loading)."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from analytics.src.chunk_reader import (
    DEFAULT_CHUNK_SIZE,
    ChunkReaderConfig,
    iter_rees46_chunks,
    resolve_default_chunksize,
    resolve_rees46_csv_path,
)
from analytics.src.dataset_config import EXPECTED_REES46_COLUMNS


class TestChunkReader(unittest.TestCase):
    """Validate bounded-memory chunked CSV reading configuration."""

    def test_default_config_and_env_override(self) -> None:
        cfg = ChunkReaderConfig()
        self.assertEqual(cfg.chunksize, DEFAULT_CHUNK_SIZE)

        previous = os.environ.get("REES46_CHUNK_SIZE")
        os.environ["REES46_CHUNK_SIZE"] = "50000"
        try:
            self.assertEqual(resolve_default_chunksize(), 50_000)
        finally:
            if previous is None:
                os.environ.pop("REES46_CHUNK_SIZE", None)
            else:
                os.environ["REES46_CHUNK_SIZE"] = previous

    def test_invalid_chunksize_and_columns_raise(self) -> None:
        with self.assertRaises(ValueError):
            ChunkReaderConfig(chunksize=0)
        with self.assertRaises(ValueError):
            ChunkReaderConfig(usecols=("non_existent_column",))

    def test_chunk_iteration_on_temp_csv_with_usecols_and_datetime(self) -> None:
        rows = [
            "2019-10-01 00:00:00 UTC,view,1001,2001,electronics.phone,acme,199.90,3001,sess-1",
            "2019-10-01 00:00:05 UTC,cart,1001,,electronics.phone,,199.90,3001,sess-1",
            "2019-10-01 00:01:00 UTC,purchase,1002,2002,,brandx,49.50,3002,sess-2",
        ]
        with tempfile.TemporaryDirectory() as tmp_dir:
            csv_path = Path(tmp_dir) / "sample.csv"
            csv_path.write_text(
                ",".join(EXPECTED_REES46_COLUMNS) + "\n" + "\n".join(rows) + "\n",
                encoding="utf-8",
            )
            cfg = ChunkReaderConfig(
                chunksize=2,
                usecols=("event_time", "event_type", "category_id", "price"),
                parse_event_time=True,
            )
            chunks = list(iter_rees46_chunks(csv_path=csv_path, config=cfg))
            self.assertEqual(len(chunks), 2)
            self.assertEqual(len(chunks[0]), 2)
            self.assertEqual(len(chunks[1]), 1)
            self.assertTrue(pd.api.types.is_datetime64_any_dtype(chunks[0]["event_time"]))
            self.assertTrue(pd.isna(chunks[0].loc[1, "category_id"]))

    def test_single_tiny_chunk_from_real_raw_file(self) -> None:
        raw_path = resolve_rees46_csv_path("2019-Oct.csv")
        self.assertTrue(raw_path.is_file())
        cfg = ChunkReaderConfig(chunksize=5, parse_event_time=True)
        chunks = list(iter_rees46_chunks(csv_path=raw_path, config=cfg, max_chunks=1))
        self.assertEqual(len(chunks), 1)
        self.assertEqual(len(chunks[0]), 5)
        self.assertEqual(tuple(chunks[0].columns), EXPECTED_REES46_COLUMNS)


if __name__ == "__main__":
    unittest.main(verbosity=2)
