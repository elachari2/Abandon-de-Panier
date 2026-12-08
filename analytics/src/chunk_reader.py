"""Chunked CSV reading configuration for large REES46 files (without full-memory load)."""

from __future__ import annotations

import os
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from analytics.src.dataset_config import (
    EXPECTED_REES46_COLUMNS,
    get_raw_data_dir,
    inspect_csv_header,
)

DEFAULT_CHUNK_SIZE: int = 200_000

REES46_DTYPES: dict[str, str] = {
    "event_time": "string",
    "event_type": "string",
    "product_id": "Int64",
    "category_id": "Int64",
    "category_code": "string",
    "brand": "string",
    "price": "float64",
    "user_id": "Int64",
    "user_session": "string",
}


def resolve_default_chunksize() -> int:
    """Read `REES46_CHUNK_SIZE` from environment or fall back to DEFAULT_CHUNK_SIZE."""
    raw_value = os.getenv("REES46_CHUNK_SIZE")
    if not raw_value:
        return DEFAULT_CHUNK_SIZE
    parsed = int(raw_value)
    if parsed <= 0:
        raise ValueError("REES46_CHUNK_SIZE must be a positive integer.")
    return parsed


@dataclass(frozen=True)
class ChunkReaderConfig:
    """Configuration for streaming REES46 CSV files in bounded-memory chunks."""

    chunksize: int = field(default_factory=resolve_default_chunksize)
    usecols: tuple[str, ...] | None = None
    dtypes: dict[str, str] = field(default_factory=lambda: dict(REES46_DTYPES))
    parse_event_time: bool = False
    encoding: str = "utf-8"
    sep: str = ","

    def __post_init__(self) -> None:
        if self.chunksize <= 0:
            raise ValueError(f"chunksize must be positive, got {self.chunksize}")
        if self.max_invalid_columns():
            raise ValueError(
                f"Unknown REES46 columns requested: {self.max_invalid_columns()}"
            )

    def max_invalid_columns(self) -> list[str]:
        if self.usecols is None:
            return []
        return [col for col in self.usecols if col not in EXPECTED_REES46_COLUMNS]

    def selected_dtypes(self, header_columns: list[str]) -> dict[str, str]:
        target_cols = self.usecols if self.usecols is not None else tuple(header_columns)
        return {col: self.dtypes[col] for col in target_cols if col in self.dtypes}


def resolve_rees46_csv_path(filename: str = "2019-Oct.csv") -> Path:
    """Return the path to a raw REES46 CSV file without duplicating it."""
    return get_raw_data_dir() / filename


def iter_rees46_chunks(
    csv_path: Path | None = None,
    config: ChunkReaderConfig | None = None,
    max_chunks: int | None = None,
) -> Iterator[pd.DataFrame]:
    """Yield DataFrame chunks from a REES46 CSV after verifying its real header."""
    if max_chunks is not None and max_chunks <= 0:
        raise ValueError(f"max_chunks must be positive when set, got {max_chunks}")

    resolved_path = csv_path if csv_path is not None else resolve_rees46_csv_path()
    if not resolved_path.is_file():
        raise FileNotFoundError(f"REES46 CSV not found: {resolved_path}")

    cfg = config if config is not None else ChunkReaderConfig()
    header_info = inspect_csv_header(resolved_path)
    header_columns = header_info["columns"]

    if cfg.usecols is not None:
        missing = [col for col in cfg.usecols if col not in header_columns]
        if missing:
            raise ValueError(f"Requested columns missing in CSV header: {missing}")

    read_kwargs = {
        "chunksize": cfg.chunksize,
        "dtype": cfg.selected_dtypes(header_columns),
        "encoding": cfg.encoding,
        "sep": cfg.sep,
    }
    if cfg.usecols is not None:
        read_kwargs["usecols"] = list(cfg.usecols)

    with pd.read_csv(resolved_path, **read_kwargs) as reader:
        for index, chunk in enumerate(reader, start=1):
            if cfg.parse_event_time and "event_time" in chunk.columns:
                chunk["event_time"] = pd.to_datetime(
                    chunk["event_time"], utc=True, errors="coerce"
                )
            yield chunk
            if max_chunks is not None and index >= max_chunks:
                break
