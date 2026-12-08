"""Streaming e-commerce event analysis for REES46 (Ticket 3)."""

from __future__ import annotations

from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from analytics.src.chunk_reader import ChunkReaderConfig, iter_rees46_chunks, resolve_rees46_csv_path

EVENT_BIT_MAP: dict[str, int] = {
    "view": 1,
    "cart": 2,
    "purchase": 4,
}

EXPECTED_CANDIDATE_EVENTS: tuple[str, ...] = (
    "view",
    "cart",
    "remove_from_cart",
    "purchase",
)

WEEKDAY_ORDER: tuple[str, ...] = (
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
)


def _merge_entity_flags(keys_list: list[np.ndarray], flags_list: list[np.ndarray]) -> tuple[np.ndarray, np.ndarray]:
    """Merge (entity_key, bitmask_flag) pairs across chunks using bitwise-OR."""
    if not keys_list:
        return np.array([], dtype=np.uint64), np.array([], dtype=np.uint8)

    all_keys = np.concatenate(keys_list)
    all_flags = np.concatenate(flags_list)
    if all_keys.size == 0:
        return all_keys, all_flags

    order = np.argsort(all_keys, kind="mergesort")
    sorted_keys = all_keys[order]
    sorted_flags = all_flags[order]

    change_mask = np.empty(sorted_keys.size, dtype=bool)
    change_mask[0] = True
    change_mask[1:] = sorted_keys[1:] != sorted_keys[:-1]
    group_starts = np.flatnonzero(change_mask)

    unique_keys = sorted_keys[group_starts]
    merged_flags = np.bitwise_or.reduceat(sorted_flags, group_starts)
    return unique_keys, merged_flags


def _summarize_bitmask_funnel(flags: np.ndarray) -> dict[str, Any]:
    """Summarize exact combination counts and explicit-denominator conversion metrics."""
    total_entities = int(flags.size)
    counts_arr = np.bincount(flags, minlength=8)
    bit_labels = {
        1: "view_only",
        2: "cart_only",
        3: "view_and_cart_no_purchase",
        4: "purchase_only",
        5: "view_and_purchase_no_cart",
        6: "cart_and_purchase_no_view",
        7: "view_cart_and_purchase",
    }
    combinations = {label: int(counts_arr[bit]) for bit, label in bit_labels.items()}

    with_view = int(np.sum((flags & 1) > 0))
    with_cart = int(np.sum((flags & 2) > 0))
    with_purchase = int(np.sum((flags & 4) > 0))
    with_view_and_cart = int(np.sum((flags & 3) == 3))
    with_cart_and_purchase = int(np.sum((flags & 6) == 6))
    with_cart_without_purchase = int(np.sum((flags & 6) == 2))

    def _safe_pct(num: int, den: int) -> float | None:
        return round((num / den) * 100.0, 4) if den > 0 else None

    return {
        "total_distinct": total_entities,
        "combinations": combinations,
        "entities_with_view": with_view,
        "entities_with_cart": with_cart,
        "entities_with_purchase": with_purchase,
        "entities_with_view_and_cart": with_view_and_cart,
        "entities_with_cart_and_purchase": with_cart_and_purchase,
        "entities_with_cart_without_purchase": with_cart_without_purchase,
        "rates_pct": {
            "share_with_view": _safe_pct(with_view, total_entities),
            "share_with_cart": _safe_pct(with_cart, total_entities),
            "share_with_purchase": _safe_pct(with_purchase, total_entities),
            "view_to_cart_conditional_on_view": _safe_pct(with_view_and_cart, with_view),
            "cart_to_purchase_conditional_on_cart": _safe_pct(with_cart_and_purchase, with_cart),
            "preliminary_cart_abandonment_conditional_on_cart": _safe_pct(with_cart_without_purchase, with_cart),
        },
    }


def _accumulate_crosstab(
    target: dict[str, dict[str, int]],
    keys: pd.Series,
    event_types: pd.Series,
    missing_label: str = "<MISSING>",
) -> None:
    """Accumulate per-key event_type counts from a chunk using factorize+bincount."""
    clean_keys = keys.fillna(missing_label).astype(str)
    key_codes, key_uniques = pd.factorize(clean_keys, sort=False)
    evt_codes, evt_uniques = pd.factorize(event_types.astype(str), sort=False)
    n_evts = len(evt_uniques)
    flat_idx = key_codes * n_evts + evt_codes
    counts = np.bincount(flat_idx, minlength=len(key_uniques) * n_evts).reshape(len(key_uniques), n_evts)

    for r_idx, key_val in enumerate(key_uniques):
        bucket = target[str(key_val)]
        for c_idx, evt_val in enumerate(evt_uniques):
            c = int(counts[r_idx, c_idx])
            if c:
                bucket[str(evt_val)] = bucket.get(str(evt_val), 0) + c


def _format_dimension_table(
    dim_counts: dict[str, dict[str, int]],
    top_n: int | None = None,
) -> list[dict[str, Any]]:
    """Convert accumulated {key: {event_type: count}} dict into sorted records."""
    rows: list[dict[str, Any]] = []
    for key, counts in dim_counts.items():
        v = counts.get("view", 0)
        c = counts.get("cart", 0)
        p = counts.get("purchase", 0)
        total = sum(counts.values())
        rows.append(
            {
                "key": key,
                "view": v,
                "cart": c,
                "purchase": p,
                "total_events": total,
                "cart_per_view_pct": round((c / v) * 100.0, 4) if v > 0 else None,
                "purchase_per_cart_pct": round((p / c) * 100.0, 4) if c > 0 else None,
                "purchase_per_view_pct": round((p / v) * 100.0, 4) if v > 0 else None,
            }
        )
    rows.sort(key=lambda r: r["total_events"], reverse=True)
    return rows[:top_n] if top_n is not None else rows


def analyze_rees46_events(
    csv_path: Path | None = None,
    chunksize: int = 500_000,
    max_chunks: int | None = None,
    top_n_products: int = 15,
    top_n_dimensions: int = 15,
) -> dict[str, Any]:
    """Run a streaming, bounded-memory event analysis across REES46 CSV chunks."""
    resolved = csv_path if csv_path is not None else resolve_rees46_csv_path()

    fast_dtypes = {
        "event_time": "object",
        "event_type": "object",
        "product_id": "Int64",
        "category_code": "object",
        "brand": "object",
        "price": "float64",
        "user_id": "Int64",
        "user_session": "object",
    }
    cfg = ChunkReaderConfig(
        chunksize=chunksize,
        usecols=(
            "event_time",
            "event_type",
            "product_id",
            "category_code",
            "brand",
            "price",
            "user_id",
            "user_session",
        ),
        dtypes=fast_dtypes,
        parse_event_time=False,
    )

    total_events = 0
    chunks_processed = 0
    event_type_counts: Counter[str] = Counter()

    daily_events: dict[str, dict[str, int]] = defaultdict(dict)
    hourly_events: dict[str, dict[str, int]] = defaultdict(dict)
    weekday_events: dict[str, dict[str, int]] = defaultdict(dict)
    category_events: dict[str, dict[str, int]] = defaultdict(dict)
    sector_events: dict[str, dict[str, int]] = defaultdict(dict)
    brand_events: dict[str, dict[str, int]] = defaultdict(dict)

    product_view: Counter[int] = Counter()
    product_cart: Counter[int] = Counter()
    product_purchase: Counter[int] = Counter()
    product_meta: dict[int, tuple[str | None, str | None, float | None]] = {}

    session_keys_chunks: list[np.ndarray] = []
    session_flags_chunks: list[np.ndarray] = []
    missing_user_session_events = 0

    user_keys_chunks: list[np.ndarray] = []
    user_flags_chunks: list[np.ndarray] = []
    missing_user_id_events = 0

    for chunk in iter_rees46_chunks(csv_path=resolved, config=cfg, max_chunks=max_chunks):
        chunks_processed += 1
        total_events += len(chunk)

        evt_series = chunk["event_type"].fillna("<MISSING>").astype(str)
        vc = evt_series.value_counts()
        for k, v in vc.items():
            event_type_counts[str(k)] += int(v)

        # Temporal breakdowns
        dt = pd.to_datetime(
            chunk["event_time"],
            format="%Y-%m-%d %H:%M:%S UTC",
            exact=True,
            utc=True,
            errors="coerce",
        )
        valid_dt_mask = dt.notna()
        if valid_dt_mask.any():
            ev_valid = evt_series.loc[valid_dt_mask]
            dt_valid = dt.loc[valid_dt_mask]
            _accumulate_crosstab(daily_events, chunk.loc[valid_dt_mask, "event_time"].astype(str).str.slice(0, 10), ev_valid)
            _accumulate_crosstab(hourly_events, dt_valid.dt.hour, ev_valid)
            _accumulate_crosstab(weekday_events, dt_valid.dt.weekday, ev_valid)

        # Category, top-level sector, and brand breakdowns
        cat_series = chunk["category_code"]
        _accumulate_crosstab(category_events, cat_series, evt_series)
        sector_series = cat_series.dropna().astype(str).str.split(".", n=1).str[0].reindex(chunk.index)
        _accumulate_crosstab(sector_events, sector_series, evt_series)
        _accumulate_crosstab(brand_events, chunk["brand"], evt_series)

        # Product counts per event_type
        valid_prod_mask = chunk["product_id"].notna()
        if valid_prod_mask.any():
            p_sub = chunk.loc[valid_prod_mask, ["product_id", "event_type", "category_code", "brand", "price"]]
            for evt_name, counter in (("view", product_view), ("cart", product_cart), ("purchase", product_purchase)):
                sub_pids = p_sub.loc[p_sub["event_type"] == evt_name, "product_id"].to_numpy(dtype=np.int64)
                if sub_pids.size > 0:
                    uniq_p, cnt_p = np.unique(sub_pids, return_counts=True)
                    for pid_val, cnt_val in zip(uniq_p.tolist(), cnt_p.tolist()):
                        counter[pid_val] += cnt_val

            # Keep lightweight representative metadata for products seen
            new_mask = ~p_sub["product_id"].isin(product_meta)
            if new_mask.any():
                first_seen = p_sub.loc[new_mask].drop_duplicates(subset=["product_id"], keep="first")
                for row in first_seen.itertuples(index=False):
                    product_meta[int(row.product_id)] = (
                        None if pd.isna(row.category_code) else str(row.category_code),
                        None if pd.isna(row.brand) else str(row.brand),
                        None if pd.isna(row.price) else float(row.price),
                    )

        # Session & user bitmask aggregation (bounded RAM via chunk-level deduplication)
        flags_arr = evt_series.map(EVENT_BIT_MAP).fillna(0).to_numpy(dtype=np.uint8)

        sess_mask = chunk["user_session"].notna().to_numpy()
        missing_user_session_events += int((~sess_mask).sum())
        if sess_mask.any():
            codes, uniques = pd.factorize(chunk.loc[sess_mask, "user_session"], sort=False)
            s_flags = np.zeros(len(uniques), dtype=np.uint8)
            np.bitwise_or.at(s_flags, codes, flags_arr[sess_mask])
            s_hashes = pd.util.hash_pandas_object(pd.Series(uniques), index=False).to_numpy(dtype=np.uint64)
            session_keys_chunks.append(s_hashes)
            session_flags_chunks.append(s_flags)

        user_mask = chunk["user_id"].notna().to_numpy()
        missing_user_id_events += int((~user_mask).sum())
        if user_mask.any():
            u_vals = chunk.loc[user_mask, "user_id"].to_numpy(dtype=np.int64)
            codes_u, uniques_u = pd.factorize(u_vals, sort=False)
            u_flags = np.zeros(len(uniques_u), dtype=np.uint8)
            np.bitwise_or.at(u_flags, codes_u, flags_arr[user_mask])
            user_keys_chunks.append(np.asarray(uniques_u, dtype=np.uint64))
            user_flags_chunks.append(u_flags)

    # Merge session & user bitmasks across chunks
    _, merged_session_flags = _merge_entity_flags(session_keys_chunks, session_flags_chunks)
    _, merged_user_flags = _merge_entity_flags(user_keys_chunks, user_flags_chunks)

    session_funnel = _summarize_bitmask_funnel(merged_session_flags)
    session_funnel["excluded_missing_user_session_events"] = missing_user_session_events
    user_funnel = _summarize_bitmask_funnel(merged_user_flags)
    user_funnel["excluded_missing_user_id_events"] = missing_user_id_events

    # Event-type summary including explicit verification of candidate types
    event_distribution: list[dict[str, Any]] = []
    for evt_name in sorted(set(EXPECTED_CANDIDATE_EVENTS) | set(event_type_counts.keys())):
        cnt = event_type_counts.get(evt_name, 0)
        event_distribution.append(
            {
                "event_type": evt_name,
                "present": cnt > 0,
                "count": cnt,
                "pct": round((cnt / total_events) * 100.0, 4) if total_events > 0 else 0.0,
            }
        )
    event_distribution.sort(key=lambda r: r["count"], reverse=True)

    # Event-level ratios (distinct from session/user rates)
    v_cnt = event_type_counts.get("view", 0)
    c_cnt = event_type_counts.get("cart", 0)
    p_cnt = event_type_counts.get("purchase", 0)
    event_level_ratios = {
        "cart_events_per_view_event_pct": round((c_cnt / v_cnt) * 100.0, 4) if v_cnt > 0 else None,
        "purchase_events_per_cart_event_pct": round((p_cnt / c_cnt) * 100.0, 4) if c_cnt > 0 else None,
        "purchase_events_per_view_event_pct": round((p_cnt / v_cnt) * 100.0, 4) if v_cnt > 0 else None,
    }

    def _top_products_table(counter: Counter[int]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for pid, cnt in counter.most_common(top_n_products):
            v = product_view.get(pid, 0)
            c = product_cart.get(pid, 0)
            p = product_purchase.get(pid, 0)
            cat_code, brand_name, sample_price = product_meta.get(pid, (None, None, None))
            rows.append(
                {
                    "product_id": pid,
                    "metric_count": cnt,
                    "view_events": v,
                    "cart_events": c,
                    "purchase_events": p,
                    "cart_per_view_pct": round((c / v) * 100.0, 2) if v > 0 else None,
                    "purchase_per_cart_pct": round((p / c) * 100.0, 2) if c > 0 else None,
                    "category_code": cat_code,
                    "brand": brand_name,
                    "sample_price": sample_price,
                }
            )
        return rows

    # Product-level rank correlation across products with >= 100 views
    all_pids = set(product_view.keys()) | set(product_cart.keys()) | set(product_purchase.keys())
    prod_df = pd.DataFrame(
        [
            {
                "product_id": pid,
                "view": product_view.get(pid, 0),
                "cart": product_cart.get(pid, 0),
                "purchase": product_purchase.get(pid, 0),
            }
            for pid in all_pids
        ]
    )
    if not prod_df.empty:
        corr_spearman = prod_df[["view", "cart", "purchase"]].corr(method="spearman").round(4).to_dict()
        corr_pearson = prod_df[["view", "cart", "purchase"]].corr(method="pearson").round(4).to_dict()
    else:
        corr_spearman = {}
        corr_pearson = {}

    hourly_formatted = {f"{int(k):02d}": v for k, v in hourly_events.items()}
    weekday_formatted = {WEEKDAY_ORDER[int(k)]: v for k, v in weekday_events.items()}
    daily_table = sorted(_format_dimension_table(daily_events), key=lambda r: r["key"])
    hourly_table = sorted(_format_dimension_table(hourly_formatted), key=lambda r: r["key"])
    weekday_rank = {name: i for i, name in enumerate(WEEKDAY_ORDER)}
    weekday_table = sorted(_format_dimension_table(weekday_formatted), key=lambda r: weekday_rank.get(r["key"], 99))

    return {
        "scope": "COMPLET (100% des lignes lues)" if max_chunks is None else f"PARTIEL ({chunks_processed} chunks)",
        "chunks_processed": chunks_processed,
        "total_events": total_events,
        "distinct_products": len(all_pids),
        "event_type_distribution": event_distribution,
        "event_level_ratios": event_level_ratios,
        "temporal": {
            "daily": daily_table,
            "hourly_utc": hourly_table,
            "weekday_utc": weekday_table,
        },
        "top_products": {
            "most_viewed": _top_products_table(product_view),
            "most_carted": _top_products_table(product_cart),
            "most_purchased": _top_products_table(product_purchase),
            "product_event_correlations": {
                "num_products": len(prod_df),
                "spearman": corr_spearman,
                "pearson": corr_pearson,
            },
        },
        "categories": {
            "top_category_codes": _format_dimension_table(category_events, top_n=top_n_dimensions),
            "sectors_level_1": _format_dimension_table(sector_events),
        },
        "brands": {
            "top_brands": _format_dimension_table(brand_events, top_n=top_n_dimensions),
        },
        "funnel_by_session": session_funnel,
        "funnel_by_user": user_funnel,
    }
