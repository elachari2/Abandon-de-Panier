"""Spark data loader and source auditor for ML datasets (Ticket B7).

Reads Delta Gold (`/opt/lakehouse/gold/session_features`) or Parquet sources
strictly read-only, without altering Bronze, Silver, Gold, or analytics files.
Detects Spark 3.5.3 Parquet incompatibility (`TIMESTAMP(NANOS)`) explicitly.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from streaming.lakehouse.delta_tables import is_delta_table


class SourceLoadError(RuntimeError):
    """Raised when an ML source cannot be loaded cleanly in Spark."""


def load_ml_dataframe(
    spark: SparkSession,
    source_path: Path | str,
    source_format: str = "auto",
) -> DataFrame:
    """Load an ML dataset from Delta or Parquet cleanly into Spark.

    Never modifies the underlying data files.
    """
    path = Path(source_path)
    if not path.exists():
        raise SourceLoadError(f"ML data source not found: {path}")

    fmt = source_format
    if fmt == "auto":
        fmt = "delta" if is_delta_table(path) else "parquet"

    try:
        if fmt == "delta":
            return spark.read.format("delta").load(str(path))
        if fmt == "parquet":
            return spark.read.parquet(str(path))
        raise SourceLoadError(f"Unsupported ML source format: {fmt}")
    except Exception as exc:
        msg = str(exc)
        if "TIMESTAMP(NANOS" in msg or "Illegal Parquet type" in msg:
            raise SourceLoadError(
                f"Parquet file '{path}' contains TIMESTAMP(NANOS) incompatible with "
                f"Spark 3.5.3 reader (caused by pandas/pyarrow nanosecond timestamp export): {exc}"
            ) from exc
        raise SourceLoadError(f"Failed to read {fmt} source '{path}': {exc}") from exc


def inspect_parquet_with_pandas_fallback(path: Path | str) -> dict[str, Any]:
    """Read-only forensic inspection of a Parquet file using PyArrow/pandas when Spark rejects it.

    Used strictly for diagnostic auditing (never alters the file and never feeds unvalidated
    data into model training).
    """
    file_path = Path(path)
    if not file_path.is_file():
        return {"exists": False, "path": str(file_path)}

    try:
        import pandas as pd

        df = pd.read_parquet(file_path)
    except Exception as exc:
        return {
            "exists": True,
            "path": str(file_path),
            "size_bytes": int(file_path.stat().st_size),
            "pandas_parquet_readable": False,
            "fallback_error": str(exc),
        }
    info: dict[str, Any] = {
        "exists": True,
        "path": str(file_path),
        "size_bytes": int(file_path.stat().st_size),
        "row_count": int(len(df)),
        "columns": list(df.columns),
        "null_counts": {c: int(df[c].isna().sum()) for c in df.columns},
    }
    if "target_purchased" in df.columns:
        info["target_counts"] = {str(k): int(v) for k, v in df["target_purchased"].value_counts(dropna=False).items()}
    if "temporal_split" in df.columns:
        info["split_counts"] = {str(k): int(v) for k, v in df["temporal_split"].value_counts(dropna=False).items()}
    if "is_multi_user_session" in df.columns:
        info["multi_user_counts"] = {
            str(k): int(v) for k, v in df["is_multi_user_session"].value_counts(dropna=False).items()
        }
    if "t0_first_cart_time" in df.columns:
        info["t0_min_utc"] = str(df["t0_first_cart_time"].min())
        info["t0_max_utc"] = str(df["t0_first_cart_time"].max())
    if "user_session" in df.columns:
        info["duplicate_sessions"] = int(df["user_session"].duplicated().sum())
    return info
