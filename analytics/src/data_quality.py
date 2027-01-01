"""Reusable data quality checks and streaming audit for REES46 datasets (Ticket 5)."""

from __future__ import annotations

from collections import Counter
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
from analytics.src.dataset_config import EXPECTED_REES46_COLUMNS, inspect_csv_header

KNOWN_EVENT_TYPES: frozenset[str] = frozenset({"view", "cart", "purchase"})
UUID_REGEX = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
EVENT_KEY_COLUMNS: tuple[str, ...] = (
    "event_time",
    "event_type",
    "product_id",
    "user_id",
    "user_session",
)


def check_missing_values(df: pd.DataFrame) -> dict[str, dict[str, int]]:
    """Count NaN/None and empty/whitespace-only strings per column."""
    result: dict[str, dict[str, int]] = {}
    for col in df.columns:
        null_count = int(df[col].isna().sum())
        empty_str_count = 0
        if df[col].dtype == object or pd.api.types.is_string_dtype(df[col]):
            non_na = df[col].dropna()
            if not non_na.empty:
                empty_str_count = int((non_na.astype(str).str.strip() == "").sum())
        result[str(col)] = {"null_count": null_count, "empty_string_count": empty_str_count}
    return result


def check_exact_duplicates(df: pd.DataFrame) -> dict[str, int]:
    """Count exact full-row duplicates and event-key duplicates in a DataFrame."""
    full_dups = int(df.duplicated().sum())
    key_cols = [c for c in EVENT_KEY_COLUMNS if c in df.columns]
    key_dups = int(df.duplicated(subset=key_cols).sum()) if key_cols else 0
    return {"full_row_duplicates": full_dups, "event_key_duplicates": key_dups}


def check_missing_user_ids(df: pd.DataFrame) -> dict[str, int]:
    """Check missing or non-positive user_id values."""
    if "user_id" not in df.columns:
        return {"missing_count": 0, "non_positive_count": 0}
    missing = int(df["user_id"].isna().sum())
    non_na = df["user_id"].dropna()
    non_positive = int((non_na <= 0).sum()) if not non_na.empty else 0
    return {"missing_count": missing, "non_positive_count": non_positive}


def check_missing_user_sessions(df: pd.DataFrame) -> dict[str, int]:
    """Check missing, empty, or non-UUID user_session values."""
    if "user_session" not in df.columns:
        return {"missing_count": 0, "empty_count": 0, "non_uuid_count": 0}
    missing = int(df["user_session"].isna().sum())
    non_na = df["user_session"].dropna()
    if non_na.empty:
        return {"missing_count": missing, "empty_count": 0, "non_uuid_count": 0}
    empty_count = int((non_na.astype(str).str.strip() == "").sum())
    sess_pa = pa.array(non_na.astype(str).tolist(), type=pa.string())
    valid_uuid = pc.match_substring_regex(sess_pa, UUID_REGEX)
    non_uuid = int(pc.sum(pc.invert(valid_uuid)).as_py() or 0)
    return {"missing_count": missing, "empty_count": empty_count, "non_uuid_count": non_uuid}


def check_invalid_product_ids(df: pd.DataFrame) -> dict[str, int]:
    """Check missing or non-positive product_id and category_id values."""
    res = {
        "missing_product_id": 0,
        "non_positive_product_id": 0,
        "missing_category_id": 0,
        "non_positive_category_id": 0,
    }
    if "product_id" in df.columns:
        res["missing_product_id"] = int(df["product_id"].isna().sum())
        non_na_p = df["product_id"].dropna()
        if not non_na_p.empty:
            res["non_positive_product_id"] = int((non_na_p <= 0).sum())
    if "category_id" in df.columns:
        res["missing_category_id"] = int(df["category_id"].isna().sum())
        non_na_c = df["category_id"].dropna()
        if not non_na_c.empty:
            res["non_positive_category_id"] = int((non_na_c <= 0).sum())
    return res


def check_event_time_validity(
    df: pd.DataFrame,
    expected_start: str | None = None,
    expected_end: str | None = None,
    prev_valid_timestamp: pd.Timestamp | None = None,
) -> dict[str, Any]:
    """Validate UTC timestamp format, expected date bounds, and row-order monotonicity."""
    if "event_time" not in df.columns or df.empty:
        return {
            "missing_count": 0,
            "invalid_format_count": 0,
            "out_of_range_count": 0,
            "chronology_inversions": 0,
            "min_timestamp": None,
            "max_timestamp": None,
            "last_valid_timestamp": prev_valid_timestamp,
        }

    missing = int(df["event_time"].isna().sum())
    parsed = pd.to_datetime(
        df["event_time"],
        format="%Y-%m-%d %H:%M:%S UTC",
        exact=True,
        utc=True,
        errors="coerce",
    )
    non_na_raw = df["event_time"].notna()
    invalid_format = int((non_na_raw & parsed.isna()).sum())

    valid = parsed.dropna()
    out_of_range = 0
    if not valid.empty:
        if expected_start is not None:
            out_of_range += int((valid < pd.Timestamp(expected_start, tz="UTC") if pd.Timestamp(expected_start).tzinfo is None else valid < pd.Timestamp(expected_start)).sum())
        if expected_end is not None:
            end_ts = pd.Timestamp(expected_end, tz="UTC") if pd.Timestamp(expected_end).tzinfo is None else pd.Timestamp(expected_end)
            out_of_range += int((valid > end_ts).sum())

    inversions = 0
    last_ts = prev_valid_timestamp
    if not valid.empty:
        valid_ns = valid.dt.as_unit("ns") if hasattr(valid.dt, "as_unit") else valid.astype("datetime64[ns, UTC]")
        vals_ns = valid_ns.astype("int64").to_numpy()
        if prev_valid_timestamp is not None:
            prev_ns = (
                int(prev_valid_timestamp.as_unit("ns").value)
                if hasattr(prev_valid_timestamp, "as_unit")
                else int(prev_valid_timestamp.value)
            )
            if vals_ns[0] < prev_ns:
                inversions += 1
        if vals_ns.size > 1:
            inversions += int(np.sum(vals_ns[1:] < vals_ns[:-1]))
        last_ts = valid.iloc[-1]

    return {
        "missing_count": missing,
        "invalid_format_count": invalid_format,
        "out_of_range_count": out_of_range,
        "chronology_inversions": inversions,
        "min_timestamp": valid.min() if not valid.empty else None,
        "max_timestamp": valid.max() if not valid.empty else None,
        "last_valid_timestamp": last_ts,
    }


def check_price_validity(df: pd.DataFrame) -> dict[str, int]:
    """Check missing, non-finite, negative, and zero prices."""
    if "price" not in df.columns:
        return {
            "missing_count": 0,
            "non_finite_count": 0,
            "negative_count": 0,
            "zero_count": 0,
            "positive_count": 0,
        }
    missing = int(df["price"].isna().sum())
    vals = df["price"].dropna().to_numpy(dtype=np.float64)
    if vals.size == 0:
        return {
            "missing_count": missing,
            "non_finite_count": 0,
            "negative_count": 0,
            "zero_count": 0,
            "positive_count": 0,
        }
    finite_mask = np.isfinite(vals)
    non_finite = int(np.sum(~finite_mask))
    finite_vals = vals[finite_mask]
    return {
        "missing_count": missing,
        "non_finite_count": non_finite,
        "negative_count": int(np.sum(finite_vals < 0)),
        "zero_count": int(np.sum(finite_vals == 0)),
        "positive_count": int(np.sum(finite_vals > 0)),
    }


def check_event_types(
    df: pd.DataFrame,
    allowed_types: frozenset[str] = KNOWN_EVENT_TYPES,
) -> dict[str, Any]:
    """Check missing or unknown event_type values against expected domain."""
    if "event_type" not in df.columns:
        return {"missing_count": 0, "unknown_counts": {}, "known_counts": {}}
    missing = int(df["event_type"].isna().sum())
    vc = df["event_type"].dropna().astype(str).value_counts()
    known_counts: dict[str, int] = {}
    unknown_counts: dict[str, int] = {}
    for evt, cnt in vc.items():
        if evt in allowed_types:
            known_counts[str(evt)] = int(cnt)
        else:
            unknown_counts[str(evt)] = int(cnt)
    return {
        "missing_count": missing,
        "unknown_counts": unknown_counts,
        "known_counts": known_counts,
    }


def check_data_inconsistencies(df: pd.DataFrame) -> dict[str, int]:
    """Detect domain/structural inconsistencies within a DataFrame."""
    res = {
        "purchase_with_zero_price": 0,
        "category_code_without_category_id": 0,
        "category_id_without_category_code": 0,
        "sessions_with_multiple_users": 0,
        "products_with_multiple_categories": 0,
        "products_with_multiple_brands": 0,
    }
    if {"event_type", "price"}.issubset(df.columns):
        res["purchase_with_zero_price"] = int(
            ((df["event_type"] == "purchase") & (df["price"] == 0)).sum()
        )
    if {"category_code", "category_id"}.issubset(df.columns):
        res["category_code_without_category_id"] = int(
            (df["category_code"].notna() & df["category_id"].isna()).sum()
        )
        res["category_id_without_category_code"] = int(
            (df["category_id"].notna() & df["category_code"].isna()).sum()
        )
    if {"user_session", "user_id"}.issubset(df.columns):
        valid_su = df.dropna(subset=["user_session", "user_id"])
        if not valid_su.empty:
            n_users_per_sess = valid_su.groupby("user_session", sort=False)["user_id"].nunique()
            res["sessions_with_multiple_users"] = int((n_users_per_sess > 1).sum())
    if {"product_id", "category_id"}.issubset(df.columns):
        valid_pc = df.dropna(subset=["product_id", "category_id"])
        if not valid_pc.empty:
            n_cats = valid_pc.groupby("product_id", sort=False)["category_id"].nunique()
            res["products_with_multiple_categories"] = int((n_cats > 1).sum())
    if {"product_id", "brand"}.issubset(df.columns):
        valid_pb = df.dropna(subset=["product_id", "brand"])
        if not valid_pb.empty:
            n_brands = valid_pb.groupby("product_id", sort=False)["brand"].nunique()
            res["products_with_multiple_brands"] = int((n_brands > 1).sum())
    return res


def _find_candidate_duplicate_hashes(
    buckets: list[list[np.ndarray]],
) -> set[int]:
    """Identify 64-bit hashes occurring more than once across 16 modulo buckets."""
    dup_hashes: set[int] = set()
    for bucket_chunks in buckets:
        if not bucket_chunks:
            continue
        arr = np.concatenate(bucket_chunks)
        if arr.size < 2:
            continue
        arr.sort()
        dup_mask = arr[1:] == arr[:-1]
        if np.any(dup_mask):
            dup_hashes.update(int(x) for x in np.unique(arr[1:][dup_mask]))
    return dup_hashes


def _verify_exact_duplicates_pass2(
    csv_path: Path,
    cfg: ChunkReaderConfig,
    candidate_full_hashes: set[int],
    candidate_key_hashes: set[int],
    max_chunks: int | None = None,
) -> dict[str, int]:
    """Second streaming pass reading only rows matching candidate duplicate hashes."""
    if not candidate_full_hashes and not candidate_key_hashes:
        return {"global_full_row_duplicates": 0, "global_event_key_duplicates": 0}

    full_hash_arr = np.fromiter(candidate_full_hashes, dtype=np.uint64) if candidate_full_hashes else np.array([], dtype=np.uint64)
    key_hash_arr = np.fromiter(candidate_key_hashes, dtype=np.uint64) if candidate_key_hashes else np.array([], dtype=np.uint64)
    key_cols = [c for c in EVENT_KEY_COLUMNS if c in EXPECTED_REES46_COLUMNS]

    full_candidates: list[pd.DataFrame] = []
    key_candidates: list[pd.DataFrame] = []

    for chunk in iter_rees46_chunks(csv_path=csv_path, config=cfg, max_chunks=max_chunks):
        if full_hash_arr.size > 0:
            row_h = pd.util.hash_pandas_object(chunk, index=False).to_numpy(dtype=np.uint64)
            mask_full = np.isin(row_h, full_hash_arr)
            if np.any(mask_full):
                full_candidates.append(chunk.loc[mask_full])

        if key_hash_arr.size > 0:
            key_h = pd.util.hash_pandas_object(chunk[key_cols], index=False).to_numpy(dtype=np.uint64)
            mask_key = np.isin(key_h, key_hash_arr)
            if np.any(mask_key):
                key_candidates.append(chunk.loc[mask_key, key_cols])

    exact_full_dups = 0
    if full_candidates:
        full_df = pd.concat(full_candidates, ignore_index=True)
        exact_full_dups = int(full_df.duplicated().sum())

    exact_key_dups = 0
    if key_candidates:
        key_df = pd.concat(key_candidates, ignore_index=True)
        exact_key_dups = int(key_df.duplicated().sum())

    return {
        "global_full_row_duplicates": exact_full_dups,
        "global_event_key_duplicates": exact_key_dups,
    }


def run_data_quality_audit(
    csv_path: Path | None = None,
    chunksize: int = 500_000,
    max_chunks: int | None = None,
    expected_start: str | None = "2019-10-01 00:00:00 UTC",
    expected_end: str | None = "2019-10-31 23:59:59 UTC",
    check_global_duplicates: bool = True,
) -> dict[str, Any]:
    """Run all 10 data quality checks progressively across a REES46 CSV."""
    resolved = csv_path if csv_path is not None else resolve_rees46_csv_path()
    header_info = inspect_csv_header(resolved)
    columns: list[str] = header_info["columns"]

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

    total_rows = 0
    chunks_processed = 0
    missing_totals: dict[str, dict[str, int]] = {
        col: {"null_count": 0, "empty_string_count": 0} for col in columns
    }
    user_id_totals = {"missing_count": 0, "non_positive_count": 0}
    user_session_totals = {"missing_count": 0, "empty_count": 0, "non_uuid_count": 0}
    product_id_totals = {
        "missing_product_id": 0,
        "non_positive_product_id": 0,
        "missing_category_id": 0,
        "non_positive_category_id": 0,
    }
    time_totals: dict[str, Any] = {
        "missing_count": 0,
        "invalid_format_count": 0,
        "out_of_range_count": 0,
        "chronology_inversions": 0,
        "min_timestamp": None,
        "max_timestamp": None,
    }
    price_totals = {
        "missing_count": 0,
        "non_finite_count": 0,
        "negative_count": 0,
        "zero_count": 0,
        "positive_count": 0,
    }
    known_event_counts: Counter[str] = Counter()
    unknown_event_counts: Counter[str] = Counter()
    missing_event_type_count = 0

    purchase_zero_price = 0
    cat_code_without_id = 0
    cat_id_without_code = 0
    intra_chunk_full_dups = 0
    intra_chunk_key_dups = 0

    # Cross-chunk entity consistency trackers (lightweight integer/hash mappings)
    product_cat_map: dict[int, int] = {}
    products_multi_cat: set[int] = set()
    product_brand_map: dict[int, str] = {}
    products_multi_brand: set[int] = set()

    sess_user_pairs_keys: list[np.ndarray] = []
    sess_user_pairs_vals: list[np.ndarray] = []

    full_hash_buckets: list[list[np.ndarray]] = [[] for _ in range(16)]
    key_hash_buckets: list[list[np.ndarray]] = [[] for _ in range(16)]

    prev_ts: pd.Timestamp | None = None
    key_cols = [c for c in EVENT_KEY_COLUMNS if c in columns]

    for chunk in iter_rees46_chunks(csv_path=resolved, config=cfg, max_chunks=max_chunks):
        chunks_processed += 1
        total_rows += len(chunk)

        # 1. Missing values
        chunk_missing = check_missing_values(chunk)
        for col, counts in chunk_missing.items():
            missing_totals[col]["null_count"] += counts["null_count"]
            missing_totals[col]["empty_string_count"] += counts["empty_string_count"]

        # 2. Intra-chunk duplicates + bucketed global duplicate hashing
        chunk_dups = check_exact_duplicates(chunk)
        intra_chunk_full_dups += chunk_dups["full_row_duplicates"]
        intra_chunk_key_dups += chunk_dups["event_key_duplicates"]

        if check_global_duplicates:
            row_h = pd.util.hash_pandas_object(chunk, index=False).to_numpy(dtype=np.uint64)
            key_h = pd.util.hash_pandas_object(chunk[key_cols], index=False).to_numpy(dtype=np.uint64)
            row_b = row_h & np.uint64(15)
            key_b = key_h & np.uint64(15)
            for b in range(16):
                m_r = row_b == b
                if np.any(m_r):
                    full_hash_buckets[b].append(row_h[m_r])
                m_k = key_b == b
                if np.any(m_k):
                    key_hash_buckets[b].append(key_h[m_k])

        # 3. User IDs
        u_res = check_missing_user_ids(chunk)
        user_id_totals["missing_count"] += u_res["missing_count"]
        user_id_totals["non_positive_count"] += u_res["non_positive_count"]

        # 4. User sessions
        s_res = check_missing_user_sessions(chunk)
        for k in user_session_totals:
            user_session_totals[k] += s_res[k]

        # 5. Product & category IDs
        p_res = check_invalid_product_ids(chunk)
        for k in product_id_totals:
            product_id_totals[k] += p_res[k]

        # 6 & 10. Event time & chronology
        t_res = check_event_time_validity(
            chunk,
            expected_start=expected_start,
            expected_end=expected_end,
            prev_valid_timestamp=prev_ts,
        )
        time_totals["missing_count"] += t_res["missing_count"]
        time_totals["invalid_format_count"] += t_res["invalid_format_count"]
        time_totals["out_of_range_count"] += t_res["out_of_range_count"]
        time_totals["chronology_inversions"] += t_res["chronology_inversions"]
        if t_res["min_timestamp"] is not None:
            if time_totals["min_timestamp"] is None or t_res["min_timestamp"] < time_totals["min_timestamp"]:
                time_totals["min_timestamp"] = t_res["min_timestamp"]
        if t_res["max_timestamp"] is not None:
            if time_totals["max_timestamp"] is None or t_res["max_timestamp"] > time_totals["max_timestamp"]:
                time_totals["max_timestamp"] = t_res["max_timestamp"]
        prev_ts = t_res["last_valid_timestamp"]

        # 7. Price validity
        pr_res = check_price_validity(chunk)
        for k in price_totals:
            price_totals[k] += pr_res[k]

        # 8. Event types
        et_res = check_event_types(chunk)
        missing_event_type_count += et_res["missing_count"]
        for k, v in et_res["known_counts"].items():
            known_event_counts[k] += v
        for k, v in et_res["unknown_counts"].items():
            unknown_event_counts[k] += v

        # 9. Inconsistencies
        purchase_zero_price += int(((chunk["event_type"] == "purchase") & (chunk["price"] == 0)).sum())
        cat_code_without_id += int((chunk["category_code"].notna() & chunk["category_id"].isna()).sum())
        cat_id_without_code += int((chunk["category_id"].notna() & chunk["category_code"].isna()).sum())

        # Product -> category_id and product -> brand consistency across chunks
        pc_df = chunk.dropna(subset=["product_id", "category_id"])[["product_id", "category_id"]].drop_duplicates()
        for row in pc_df.itertuples(index=False):
            pid = int(row.product_id)
            cid = int(row.category_id)
            prev_cid = product_cat_map.get(pid)
            if prev_cid is None:
                product_cat_map[pid] = cid
            elif prev_cid != cid:
                products_multi_cat.add(pid)

        pb_df = chunk.dropna(subset=["product_id", "brand"])[["product_id", "brand"]].drop_duplicates()
        for row in pb_df.itertuples(index=False):
            pid = int(row.product_id)
            br = str(row.brand)
            prev_br = product_brand_map.get(pid)
            if prev_br is None:
                product_brand_map[pid] = br
            elif prev_br != br:
                products_multi_brand.add(pid)

        # Session -> user_id uniqueness (deduplicated per chunk)
        su_df = chunk.dropna(subset=["user_session", "user_id"])[["user_session", "user_id"]].drop_duplicates()
        if not su_df.empty:
            s_hash = pd.util.hash_pandas_object(su_df["user_session"], index=False).to_numpy(dtype=np.uint64)
            u_arr = su_df["user_id"].to_numpy(dtype=np.uint64)
            sess_user_pairs_keys.append(s_hash)
            sess_user_pairs_vals.append(u_arr)

    # Resolve global cross-chunk session -> multiple user_ids
    sessions_multi_users = 0
    if sess_user_pairs_keys:
        all_sh = np.concatenate(sess_user_pairs_keys)
        all_uid = np.concatenate(sess_user_pairs_vals)
        order = np.argsort(all_sh, kind="mergesort")
        s_sorted = all_sh[order]
        u_sorted = all_uid[order]
        same_s = s_sorted[1:] == s_sorted[:-1]
        diff_u = u_sorted[1:] != u_sorted[:-1]
        conflict_sessions = np.unique(s_sorted[1:][same_s & diff_u])
        sessions_multi_users = int(conflict_sessions.size)

    # Global exact duplicate verification (2-pass collision-free)
    global_dups: dict[str, Any] = {
        "checked": check_global_duplicates,
        "intra_chunk_full_row_duplicates": intra_chunk_full_dups,
        "intra_chunk_event_key_duplicates": intra_chunk_key_dups,
        "global_full_row_duplicates": None,
        "global_event_key_duplicates": None,
    }
    if check_global_duplicates:
        cand_full = _find_candidate_duplicate_hashes(full_hash_buckets)
        cand_key = _find_candidate_duplicate_hashes(key_hash_buckets)
        del full_hash_buckets, key_hash_buckets
        verified = _verify_exact_duplicates_pass2(
            csv_path=resolved,
            cfg=cfg,
            candidate_full_hashes=cand_full,
            candidate_key_hashes=cand_key,
            max_chunks=max_chunks,
        )
        global_dups.update(verified)

    missing_with_pct = {
        col: {
            **counts,
            "null_pct": round((counts["null_count"] / total_rows) * 100.0, 6) if total_rows else 0.0,
        }
        for col, counts in missing_totals.items()
    }

    return {
        "scope": "COMPLET (100% des lignes lues)" if max_chunks is None else f"PARTIEL ({chunks_processed} chunks)",
        "file_path": str(resolved),
        "chunks_processed": chunks_processed,
        "total_rows": total_rows,
        "missing_values": missing_with_pct,
        "duplicates": global_dups,
        "user_ids": user_id_totals,
        "user_sessions": user_session_totals,
        "product_and_category_ids": product_id_totals,
        "event_time": {
            "missing_count": time_totals["missing_count"],
            "invalid_format_count": time_totals["invalid_format_count"],
            "out_of_range_count": time_totals["out_of_range_count"],
            "chronology_inversions": time_totals["chronology_inversions"],
            "min_timestamp_utc": time_totals["min_timestamp"].isoformat() if time_totals["min_timestamp"] is not None else None,
            "max_timestamp_utc": time_totals["max_timestamp"].isoformat() if time_totals["max_timestamp"] is not None else None,
        },
        "price": price_totals,
        "event_types": {
            "missing_count": missing_event_type_count,
            "known_counts": dict(known_event_counts),
            "unknown_counts": dict(unknown_event_counts),
        },
        "inconsistencies": {
            "purchase_with_zero_price": purchase_zero_price,
            "category_code_without_category_id": cat_code_without_id,
            "category_id_without_category_code": cat_id_without_code,
            "sessions_with_multiple_users": sessions_multi_users,
            "products_with_multiple_categories": len(products_multi_cat),
            "products_with_multiple_brands": len(products_multi_brand),
        },
    }
