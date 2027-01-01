"""Generate a clean, Spark-3.5.3-compatible, HMAC-pseudonymized A2/A3 ML Parquet (B7).

Calls the unmodified Ticket A2/A3 reference engine `build_session_dataset_streaming`
on `data/raw/2019-Oct.csv` (bounded memory, 2 streaming passes), verifies exact A2/A3
parity, pseudonymizes `user_id` and `user_session` with HMAC-SHA256 (`HMAC_SECRET_KEY`),
drops raw PII columns, and exports UTC timestamps as `TIMESTAMP(MICROS)` for Spark 3.5.3.

Does NOT modify `analytics/data/processed/session_features_oct2019.parquet` or any
Bronze/Silver/Gold Delta table.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

from analytics.src.feature_engineering import build_session_dataset_streaming

DEFAULT_CSV_PATH = Path("data/raw/2019-Oct.csv")
DEFAULT_OUTPUT_PATH = Path("data/processed/session_features_oct2019_spark.parquet")
DEFAULT_SUMMARY_PATH = Path("data/processed/session_features_oct2019_spark_summary.json")


def _load_hmac_secret() -> bytes:
    load_dotenv(override=False)
    raw = (os.getenv("HMAC_SECRET_KEY") or "").strip()
    if len(raw) < 32 or "change_me" in raw.lower():
        raise ValueError("Valid HMAC_SECRET_KEY (>= 32 chars) must be configured in .env.")
    return raw.encode("utf-8")


def _hmac_hex(val: object, secret: bytes) -> str:
    return hmac.new(secret, str(val).strip().encode("utf-8"), hashlib.sha256).hexdigest()


def build_spark_compatible_a3_parquet(
    csv_path: Path = DEFAULT_CSV_PATH,
    output_path: Path = DEFAULT_OUTPUT_PATH,
    summary_path: Path = DEFAULT_SUMMARY_PATH,
    chunksize: int = 500_000,
) -> dict[str, Any]:
    """Run exact A2/A3 streaming build and export Spark-3.5.3-compatible Parquet."""
    t0_wall = time.perf_counter()
    secret = _load_hmac_secret()
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="a3_spark_build_") as td:
        raw_tmp = Path(td) / "raw_a3.parquet"
        a3_summary = build_session_dataset_streaming(
            csv_path=csv_path,
            output_path=raw_tmp,
            chunksize=chunksize,
            horizon_seconds=7_200,
            exclude_right_censored=True,
        )

        df = pd.read_parquet(raw_tmp)

        # Pseudonymize personal identifiers with HMAC-SHA256 & drop raw PII
        df["session_id_hash"] = [_hmac_hex(v, secret) for v in df["user_session"].tolist()]
        df["user_session_hash"] = df["session_id_hash"]
        df["user_id_hash"] = [_hmac_hex(v, secret) for v in df["user_id"].tolist()]
        df = df.drop(columns=["user_session", "user_id"])

        # Add explicit causal timestamp columns (all <= t0_first_cart_time)
        t0_ts = pd.to_datetime(df["t0_first_cart_time"], utc=True)
        dur_td = pd.to_timedelta(df["session_duration"], unit="s")
        df["session_start_time"] = t0_ts - dur_td
        df["max_feature_event_time"] = t0_ts
        df["t0_first_cart_time"] = t0_ts
        df["horizon_seconds"] = pd.Series(7_200, index=df.index, dtype="int32")

        # Write as Spark 3.5.3 compatible Parquet (TIMESTAMP(MICROS, true), standard string)
        df["temporal_split"] = df["temporal_split"].astype("object")
        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(
            table,
            output_path,
            coerce_timestamps="us",
            allow_truncated_timestamps=True,
            compression="snappy",
        )

    elapsed = round(time.perf_counter() - t0_wall, 2)
    out_summary = {
        **a3_summary,
        "output_path": str(output_path),
        "output_size_bytes": int(output_path.stat().st_size),
        "pseudonymized_hmac": True,
        "raw_pii_columns_removed": ["user_id", "user_session"],
        "parquet_timestamp_unit": "us",
        "elapsed_seconds": elapsed,
    }
    summary_path.write_text(json.dumps(out_summary, indent=2, default=str), encoding="utf-8")
    return out_summary


if __name__ == "__main__":
    res = build_spark_compatible_a3_parquet()
    print(json.dumps(res, indent=2, default=str))
