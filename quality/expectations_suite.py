"""Data quality validation suite (Great Expectations-compatible + standalone) (Ticket B5).

Validates Bronze/Silver/Gold and causal ML datasets for:
- Required fields & types
- Session identifiers
- Price values (>= 0)
- Timestamps & event types
- Missing values & duplicates
- Catalog consistency
Quarantines invalid records into a documented rejection file without silent deletion.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

ALLOWED_EVENT_TYPES = frozenset({"view", "cart", "purchase"})


def validate_events_dataframe(
    df: pd.DataFrame,
    quarantine_path: Path | None = None,
    report_path: Path | None = None,
    catalog_product_ids: set[int] | None = None,
) -> dict[str, Any]:
    """Run B5 quality expectations on an event DataFrame and isolate invalid rows."""
    required_cols = ("event_time", "event_type", "product_id", "price", "user_session")
    missing_columns = [c for c in required_cols if c not in df.columns]

    expectations: list[dict[str, Any]] = []
    expectations.append(
        {
            "expectation": "expect_table_columns_to_contain_required",
            "success": len(missing_columns) == 0,
            "details": {"missing_columns": missing_columns},
        }
    )

    if missing_columns:
        report = {
            "validated_at_utc": datetime.now(timezone.utc).isoformat(),
            "total_rows": int(len(df)),
            "valid_rows": 0,
            "invalid_rows": int(len(df)),
            "success": False,
            "expectations": expectations,
        }
        if report_path is not None:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
        return report

    ts = pd.to_datetime(df["event_time"], utc=True, errors="coerce")
    price_num = pd.to_numeric(df["price"], errors="coerce")
    pid_num = pd.to_numeric(df["product_id"], errors="coerce")

    valid_ts = ts.notna()
    valid_type = df["event_type"].isin(ALLOWED_EVENT_TYPES)
    valid_sess = df["user_session"].notna() & (df["user_session"].astype(str).str.strip() != "")
    valid_price = price_num.notna() & (price_num >= 0.0)
    valid_pid = pid_num.notna() & (pid_num > 0)

    if "user_pseudo_id" in df.columns:
        valid_uid = df["user_pseudo_id"].notna() & (df["user_pseudo_id"].astype(str).str.len() == 64)
    elif "user_id" in df.columns:
        uid_num = pd.to_numeric(df["user_id"], errors="coerce")
        valid_uid = uid_num.notna() & (uid_num > 0)
    else:
        valid_uid = pd.Series(False, index=df.index)

    is_dup = df.duplicated()
    row_valid = valid_ts & valid_type & valid_sess & valid_price & valid_pid & valid_uid & (~is_dup)

    if catalog_product_ids is not None:
        in_catalog = pid_num.isin(catalog_product_ids)
    else:
        in_catalog = pd.Series(True, index=df.index)

    expectations.extend(
        [
            {
                "expectation": "expect_column_values_to_be_valid_utc_timestamps",
                "success": bool(valid_ts.all()),
                "unexpected_count": int((~valid_ts).sum()),
            },
            {
                "expectation": "expect_column_values_to_be_in_set(event_type)",
                "success": bool(valid_type.all()),
                "unexpected_count": int((~valid_type).sum()),
            },
            {
                "expectation": "expect_column_values_to_not_be_null(user_session)",
                "success": bool(valid_sess.all()),
                "unexpected_count": int((~valid_sess).sum()),
            },
            {
                "expectation": "expect_column_values_to_be_between(price >= 0)",
                "success": bool(valid_price.all()),
                "unexpected_count": int((~valid_price).sum()),
            },
            {
                "expectation": "expect_column_values_to_be_positive(product_id)",
                "success": bool(valid_pid.all()),
                "unexpected_count": int((~valid_pid).sum()),
            },
            {
                "expectation": "expect_no_exact_duplicates",
                "success": bool((~is_dup).all()),
                "unexpected_count": int(is_dup.sum()),
            },
            {
                "expectation": "expect_catalog_consistency",
                "success": bool(in_catalog.all()),
                "unexpected_count": int((~in_catalog).sum()),
            },
        ]
    )

    invalid_df = df.loc[~row_valid].copy()
    if quarantine_path is not None and not invalid_df.empty:
        quarantine_path.parent.mkdir(parents=True, exist_ok=True)
        reasons: list[str] = []
        for idx in invalid_df.index:
            r = []
            if not valid_ts.loc[idx]:
                r.append("invalid_event_time")
            if not valid_type.loc[idx]:
                r.append("invalid_event_type")
            if not valid_sess.loc[idx]:
                r.append("missing_user_session")
            if not valid_price.loc[idx]:
                r.append("invalid_price")
            if not valid_pid.loc[idx]:
                r.append("invalid_product_id")
            if not valid_uid.loc[idx]:
                r.append("invalid_user_identifier")
            if is_dup.loc[idx]:
                r.append("exact_duplicate")
            reasons.append(",".join(r))
        invalid_df["rejection_reasons"] = reasons
        invalid_df.to_parquet(quarantine_path, index=False)

    report = {
        "validated_at_utc": datetime.now(timezone.utc).isoformat(),
        "total_rows": int(len(df)),
        "valid_rows": int(row_valid.sum()),
        "invalid_rows": int((~row_valid).sum()),
        "success": all(e["success"] for e in expectations),
        "quarantine_path": str(quarantine_path) if (quarantine_path is not None and not invalid_df.empty) else None,
        "expectations": expectations,
    }
    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def validate_causal_ml_dataset(
    parquet_path: Path,
    report_path: Path | None = None,
) -> dict[str, Any]:
    """Validate the A3/B7 causal ML Parquet dataset against B5 quality expectations.

    Supports both the canonical pseudonymized Spark ML dataset (`session_id_hash`)
    and legacy session datasets (`user_session`), and explicitly guards against
    single-class target collapse, missing temporal splits, and corrupted timestamps
    (such as pre-2019 epoch artifacts caused by non-nanosecond pandas casts).
    """
    df = pd.read_parquet(parquet_path)
    missing_total = int(df.isna().sum().sum())

    if "session_id_hash" in df.columns:
        session_key_col = "session_id_hash"
    elif "user_session" in df.columns:
        session_key_col = "user_session"
    else:
        raise ValueError("Causal ML dataset must contain either 'session_id_hash' or 'user_session'")

    raw_pii_cols_present = [c for c in ("user_id", "user_session") if c in df.columns]
    dup_sessions = int(df[session_key_col].duplicated().sum())

    unique_targets = set(df["target_purchased"].unique())
    valid_targets = bool(unique_targets.issubset({0, 1}) and (len(df) < 2 or unique_targets == {0, 1}))
    non_neg_dur = bool((df["session_duration"] >= 0.0).all())
    non_neg_views = bool((df["view_count"] >= 0).all())

    expectations: list[dict[str, Any]] = [
        {"expectation": "expect_zero_missing_values", "success": missing_total == 0, "unexpected_count": missing_total},
        {
            "expectation": "expect_unique_session_key",
            "column": session_key_col,
            "success": dup_sessions == 0,
            "unexpected_count": dup_sessions,
        },
        {
            "expectation": "expect_binary_target_purchased_both_classes",
            "success": valid_targets,
            "observed_classes": sorted(int(x) for x in unique_targets),
        },
        {"expectation": "expect_non_negative_session_duration", "success": non_neg_dur},
        {"expectation": "expect_non_negative_view_count", "success": non_neg_views},
    ]

    if "temporal_split" in df.columns:
        observed_splits = set(df["temporal_split"].astype(str).unique())
        required_splits = {"train", "validation", "test"}
        expectations.append(
            {
                "expectation": "expect_required_temporal_splits_present",
                "success": required_splits.issubset(observed_splits),
                "observed_splits": sorted(observed_splits),
            }
        )

    if "t0_first_cart_time" in df.columns:
        t0_ts = pd.to_datetime(df["t0_first_cart_time"], utc=True, errors="coerce")
        in_oct_2019 = (
            t0_ts.notna()
            & (t0_ts >= pd.Timestamp("2019-10-01 00:00:00", tz="UTC"))
            & (t0_ts < pd.Timestamp("2019-11-01 00:00:00", tz="UTC"))
        )
        expectations.append(
            {
                "expectation": "expect_t0_first_cart_time_within_oct_2019_utc",
                "success": bool(in_oct_2019.all()),
                "unexpected_count": int((~in_oct_2019).sum()),
            }
        )

    report = {
        "validated_at_utc": datetime.now(timezone.utc).isoformat(),
        "dataset_path": str(parquet_path),
        "session_key_column": session_key_col,
        "raw_pii_absent": len(raw_pii_cols_present) == 0,
        "raw_pii_columns_present": raw_pii_cols_present,
        "total_rows": int(len(df)),
        "success": all(e["success"] for e in expectations),
        "expectations": expectations,
    }
    if report_path is not None:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report
