"""Chunked profiling utilities for large REES46 CSV datasets (Ticket 2)."""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from analytics.src.chunk_reader import (
    ChunkReaderConfig,
    iter_rees46_chunks,
    resolve_rees46_csv_path,
)
from analytics.src.dataset_config import inspect_csv_header

UUID_REGEX = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"


@dataclass
class RunningStats:
    """Numerically stable running mean and variance across chunks (Chan's algorithm)."""

    count: int = 0
    mean: float = 0.0
    m2: float = 0.0
    min_val: float | None = None
    max_val: float | None = None

    def update_array(self, values: np.ndarray) -> None:
        if values.size == 0:
            return
        batch_count = int(values.size)
        batch_mean = float(np.mean(values))
        batch_m2 = float(np.sum((values - batch_mean) ** 2))
        batch_min = float(np.min(values))
        batch_max = float(np.max(values))

        if self.count == 0:
            self.count = batch_count
            self.mean = batch_mean
            self.m2 = batch_m2
            self.min_val = batch_min
            self.max_val = batch_max
            return

        delta = batch_mean - self.mean
        total_count = self.count + batch_count
        self.mean = self.mean + delta * (batch_count / total_count)
        self.m2 = (
            self.m2
            + batch_m2
            + (delta**2) * (self.count * batch_count / total_count)
        )
        self.count = total_count
        self.min_val = min(self.min_val, batch_min) if self.min_val is not None else batch_min
        self.max_val = max(self.max_val, batch_max) if self.max_val is not None else batch_max

    @property
    def std(self) -> float | None:
        if self.count < 2:
            return None
        return math.sqrt(self.m2 / (self.count - 1))


def load_sample_rows(
    csv_path: Path | None = None,
    nrows: int = 10,
) -> pd.DataFrame:
    """Read only the first `nrows` rows of a CSV file for preview."""
    resolved = csv_path if csv_path is not None else resolve_rees46_csv_path()
    cfg = ChunkReaderConfig(chunksize=nrows, parse_event_time=False)
    for chunk in iter_rees46_chunks(csv_path=resolved, config=cfg, max_chunks=1):
        return chunk
    return pd.DataFrame()


def profile_rees46_csv(
    csv_path: Path | None = None,
    chunksize: int = 500_000,
    max_chunks: int | None = None,
    sample_rows_for_partial_checks: int = 500_000,
) -> dict[str, Any]:
    """Profile a REES46 CSV progressively in chunks without loading all data into RAM.

    Returns a dictionary explicitly separating:
    - `complete_metrics`: computed over 100% of processed rows (all chunks if `max_chunks` is None)
    - `partial_metrics`: computed on bounded subset(s) (intra-chunk duplicates, first-N sample
      quantiles & cross-row duplicate check, approximate unique counts on first N rows)
    """
    resolved = csv_path if csv_path is not None else resolve_rees46_csv_path()
    header_info = inspect_csv_header(resolved)
    columns: list[str] = header_info["columns"]
    file_size_bytes = resolved.stat().st_size

    total_rows = 0
    chunks_processed = 0
    missing_counts: dict[str, int] = {col: 0 for col in columns}
    empty_string_counts: dict[str, int] = {
        col: 0 for col in ("event_time", "event_type", "category_code", "brand", "user_session")
        if col in columns
    }

    event_type_counts: Counter[str] = Counter()
    daily_counts: Counter[str] = Counter()
    category_counts: Counter[str] = Counter()
    brand_counts: Counter[str] = Counter()

    price_stats = RunningStats()
    price_negative_count = 0
    price_zero_count = 0
    price_positive_count = 0

    invalid_event_time_format_count = 0
    invalid_event_time_parse_count = 0
    min_event_time: pd.Timestamp | None = None
    max_event_time: pd.Timestamp | None = None

    non_positive_product_id = 0
    non_positive_category_id = 0
    non_positive_user_id = 0
    invalid_uuid_session_count = 0

    intra_chunk_exact_duplicates = 0
    first_sample_frames: list[pd.DataFrame] = []
    first_sample_collected = 0
    inferred_dtypes: dict[str, str] = {}

    fast_dtypes = {
        "event_time": "object",
        "event_type": "object",
        "product_id": "Int64",
        "category_id": "Int64",
        "category_code": "object",
        "brand": "object",
        "price": "float64",
        "user_id": "Int64",
        "user_session": "object",
    }
    cfg = ChunkReaderConfig(chunksize=chunksize, dtypes=fast_dtypes, parse_event_time=False)
    for chunk in iter_rees46_chunks(csv_path=resolved, config=cfg, max_chunks=max_chunks):
        chunks_processed += 1
        if not inferred_dtypes:
            inferred_dtypes = {col: str(dtype) for col, dtype in chunk.dtypes.items()}

        n_rows = len(chunk)
        total_rows += n_rows

        for col in columns:
            missing_counts[col] += int(chunk[col].isna().sum())

        for col in empty_string_counts:
            non_na = chunk[col].dropna()
            if not non_na.empty:
                empty_string_counts[col] += int((non_na.str.strip() == "").sum())

        if "event_type" in chunk.columns:
            vc = chunk["event_type"].fillna("<NA>").value_counts()
            for k, v in vc.items():
                event_type_counts[str(k)] += int(v)

        if "event_time" in chunk.columns:
            raw_time = chunk["event_time"].dropna()
            if not raw_time.empty:
                parsed_time = pd.to_datetime(
                    raw_time,
                    format="%Y-%m-%d %H:%M:%S UTC",
                    exact=True,
                    utc=True,
                    errors="coerce",
                )
                valid_mask = parsed_time.notna()
                bad_count = int((~valid_mask).sum())
                invalid_event_time_format_count += bad_count
                invalid_event_time_parse_count += bad_count

                valid_time = parsed_time.loc[valid_mask]
                if not valid_time.empty:
                    c_min = valid_time.min()
                    c_max = valid_time.max()
                    min_event_time = c_min if min_event_time is None or c_min < min_event_time else min_event_time
                    max_event_time = c_max if max_event_time is None or c_max > max_event_time else max_event_time

                    day_vc = raw_time.loc[valid_mask].str.slice(0, 10).value_counts()
                    for day_str, cnt in day_vc.items():
                        daily_counts[str(day_str)] += int(cnt)

        if "price" in chunk.columns:
            valid_price = chunk["price"].dropna().to_numpy(dtype=np.float64)
            if valid_price.size > 0:
                price_stats.update_array(valid_price)
                price_negative_count += int(np.sum(valid_price < 0))
                price_zero_count += int(np.sum(valid_price == 0))
                price_positive_count += int(np.sum(valid_price > 0))

        if "product_id" in chunk.columns:
            non_positive_product_id += int((chunk["product_id"].dropna() <= 0).sum())
        if "category_id" in chunk.columns:
            non_positive_category_id += int((chunk["category_id"].dropna() <= 0).sum())
        if "user_id" in chunk.columns:
            non_positive_user_id += int((chunk["user_id"].dropna() <= 0).sum())

        if "user_session" in chunk.columns:
            non_na_sess = chunk["user_session"].dropna()
            if not non_na_sess.empty:
                sess_pa = pa.array(non_na_sess.tolist(), type=pa.string())
                valid_uuid = pc.match_substring_regex(sess_pa, UUID_REGEX)
                invalid_uuid_session_count += int(pc.sum(pc.invert(valid_uuid)).as_py() or 0)

        if "category_code" in chunk.columns:
            cat_vc = chunk["category_code"].dropna().value_counts()
            for k, v in cat_vc.items():
                category_counts[str(k)] += int(v)

        if "brand" in chunk.columns:
            brand_vc = chunk["brand"].dropna().value_counts()
            for k, v in brand_vc.items():
                brand_counts[str(k)] += int(v)

        intra_chunk_exact_duplicates += int(chunk.duplicated().sum())

        if first_sample_collected < sample_rows_for_partial_checks:
            remaining = sample_rows_for_partial_checks - first_sample_collected
            part = chunk.iloc[:remaining].copy()
            first_sample_frames.append(part)
            first_sample_collected += len(part)

    is_complete_file = max_chunks is None
    missing_summary = {
        col: {
            "count": missing_counts[col],
            "pct": round((missing_counts[col] / total_rows) * 100, 4) if total_rows else 0.0,
        }
        for col in columns
    }

    partial_sample_stats: dict[str, Any] = {}
    if first_sample_frames:
        sample_df = pd.concat(first_sample_frames, ignore_index=True)
        valid_sample_prices = sample_df["price"].dropna() if "price" in sample_df.columns else pd.Series(dtype=float)
        key_cols = [c for c in ("event_time", "event_type", "product_id", "user_id", "user_session") if c in sample_df.columns]
        partial_sample_stats = {
            "sample_rows": int(len(sample_df)),
            "exact_full_row_duplicates_in_sample": int(sample_df.duplicated().sum()),
            "exact_event_key_duplicates_in_sample": int(sample_df.duplicated(subset=key_cols).sum()) if key_cols else None,
            "nunique_in_sample": {col: int(sample_df[col].nunique(dropna=True)) for col in columns},
            "price_quantiles_in_sample": {
                "p25": float(valid_sample_prices.quantile(0.25)) if not valid_sample_prices.empty else None,
                "median": float(valid_sample_prices.quantile(0.50)) if not valid_sample_prices.empty else None,
                "p75": float(valid_sample_prices.quantile(0.75)) if not valid_sample_prices.empty else None,
                "p95": float(valid_sample_prices.quantile(0.95)) if not valid_sample_prices.empty else None,
                "p99": float(valid_sample_prices.quantile(0.99)) if not valid_sample_prices.empty else None,
            },
        }

    return {
        "file_metadata": {
            "path": str(resolved),
            "file_size_bytes": file_size_bytes,
            "file_size_gb": round(file_size_bytes / 1_000_000_000, 3),
            "file_size_gib": round(file_size_bytes / (1024**3), 3),
            "num_columns": len(columns),
            "columns": columns,
            "dtypes_configured": inferred_dtypes,
            "chunksize": chunksize,
            "chunks_processed": chunks_processed,
            "is_complete_dataset": is_complete_file,
        },
        "complete_metrics": {
            "scope": "COMPLET (100% des lignes lues)" if is_complete_file else f"PARTIEL ({chunks_processed} chunks)",
            "total_rows": total_rows,
            "period": {
                "min_event_time_utc": min_event_time.isoformat() if min_event_time is not None else None,
                "max_event_time_utc": max_event_time.isoformat() if max_event_time is not None else None,
                "invalid_format_count": invalid_event_time_format_count,
                "invalid_parse_count": invalid_event_time_parse_count,
            },
            "missing_values": missing_summary,
            "empty_string_values": empty_string_counts,
            "event_type_distribution": dict(event_type_counts),
            "daily_event_counts": dict(sorted(daily_counts.items())),
            "price_statistics": {
                "valid_count": price_stats.count,
                "min": price_stats.min_val,
                "max": price_stats.max_val,
                "mean": round(price_stats.mean, 4) if price_stats.count else None,
                "std": round(price_stats.std, 4) if price_stats.std is not None else None,
                "negative_count": price_negative_count,
                "zero_count": price_zero_count,
                "positive_count": price_positive_count,
            },
            "anomalies": {
                "non_positive_product_id": non_positive_product_id,
                "non_positive_category_id": non_positive_category_id,
                "non_positive_user_id": non_positive_user_id,
                "non_uuid_user_session": invalid_uuid_session_count,
            },
            "distinct_categories_count": len(category_counts),
            "distinct_brands_count": len(brand_counts),
            "top_10_categories": category_counts.most_common(10),
            "top_10_brands": brand_counts.most_common(10),
        },
        "partial_metrics": {
            "scope": "PARTIEL (contrôles bornés en mémoire)",
            "intra_chunk_exact_duplicates_sum": intra_chunk_exact_duplicates,
            "intra_chunk_note": (
                "Somme des doublons exacts détectés à l'intérieur de chaque bloc de "
                f"{chunksize} lignes (ne capture pas d'éventuels doublons séparés entre blocs)."
            ),
            "initial_sample": partial_sample_stats,
        },
    }
