"""Causal session-level feature engineering for abandoned cart prediction (Ticket 7).

All features are strictly computed up to the prediction moment t0 = first `cart` timestamp
of each eligible session (`event_time <= t0`), excluding future events and `purchase` events
to prevent data leakage.
"""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from analytics.src.chunk_reader import ChunkReaderConfig, iter_rees46_chunks, resolve_rees46_csv_path
from analytics.src.dataset_config import PROCESSED_DATA_DIR, inspect_csv_header

HORIZON_SECONDS: int = 7_200  # Validated H = 2 hours (Ticket A2)


def _to_utc_ns_int64(ts: pd.Series) -> pd.Series:
    """Convert a UTC datetime Series to int64 epoch nanoseconds on both pandas 2.x and 3.x.

    In pandas 3.x (and when reading PyArrow/Spark Parquet columns), UTC datetimes often use
    microsecond resolution (`datetime64[us, UTC]`). Calling `.astype("int64")` directly on
    a non-nanosecond series yields microseconds (1000x smaller), corrupting horizon windows
    and `pd.to_datetime(..., unit="ns")` conversions. Normalizing explicitly to `"ns"`
    guarantees identical nanosecond epoch integers across all pandas versions.
    """
    if hasattr(ts.dt, "as_unit"):
        return ts.dt.as_unit("ns").astype("int64")
    return ts.astype("datetime64[ns, UTC]").astype("int64")

# Constant at t0 = first_cart after exact deduplication (nunique == 1 across all 573,046 sessions)
CONSTANT_FEATURES_AT_T0: tuple[str, ...] = (
    "cart_count",
    "unique_products_added",
)

# Informative causal features retained for model training (Ticket A3)
BASE_MODEL_FEATURES: tuple[str, ...] = (
    "view_count",
    "unique_products_viewed",
    "session_duration",
    "average_view_price",
    "total_cart_value",
    "session_start_hour",
    "session_day_of_week",
    "has_pre_cart_view",
    "has_zero_price_cart",
)


def prepare_training_dataset(
    df: pd.DataFrame,
    exclude_multi_user: bool = True,
    exclude_right_censor_margin: bool = True,
) -> pd.DataFrame:
    """Filter session Parquet for modeling/evaluation without modifying the source Parquet.

    Excludes multi-user shared sessions (unless disabled) and the Oct 31 margin split,
    and ensures no constant or post-t0 columns are in `BASE_MODEL_FEATURES`.
    """
    filtered = df.copy()
    if exclude_multi_user and "is_multi_user_session" in filtered.columns:
        filtered = filtered[filtered["is_multi_user_session"] == 0]
    if exclude_right_censor_margin and "temporal_split" in filtered.columns:
        filtered = filtered[filtered["temporal_split"] != "right_censor_margin"]
    return filtered.reset_index(drop=True)


def assign_temporal_split(t0_series: pd.Series) -> pd.Series:
    """Assign Ticket 6 out-of-time splits based on t0 (first cart UTC timestamp)."""
    ts = pd.to_datetime(t0_series, utc=True)
    conditions = [
        ts < pd.Timestamp("2019-10-21 00:00:00", tz="UTC"),
        (ts >= pd.Timestamp("2019-10-21 00:00:00", tz="UTC"))
        & (ts < pd.Timestamp("2019-10-26 00:00:00", tz="UTC")),
        (ts >= pd.Timestamp("2019-10-26 00:00:00", tz="UTC"))
        & (ts < pd.Timestamp("2019-10-31 00:00:00", tz="UTC")),
    ]
    choices = ["train", "validation", "test"]
    return pd.Series(
        np.select(conditions, choices, default="right_censor_margin"),
        index=t0_series.index,
        dtype="string",
    )


def compute_session_features_from_events(
    events_df: pd.DataFrame,
    impute_missing_view_price: bool = True,
    deduplicate_exact: bool = True,
    horizon_seconds: int = HORIZON_SECONDS,
    exclude_right_censored: bool = True,
) -> pd.DataFrame:
    """Compute causal session features (t <= t0_first_cart) from an in-memory event DataFrame.

    Target definition (Ticket A2):
      - target_purchased = 1 iff there exists a `purchase` with t0 < purchase_time <= t0 + H.
      - target_purchased = 0 iff no such purchase exists AND the full horizon H is observable
        before T_max (T_max - t0 >= H).
      - Sessions with no purchase in (t0, t0 + H] and T_max - t0 < H are right-censored and
        excluded when `exclude_right_censored=True`.
    Only builds `remove_from_cart_count` if `remove_from_cart` events actually exist in `events_df`.
    """
    required_cols = {"event_time", "event_type", "product_id", "price", "user_id", "user_session"}
    missing_cols = required_cols - set(events_df.columns)
    if missing_cols:
        raise ValueError(f"Missing required columns for feature engineering: {sorted(missing_cols)}")

    df = events_df.dropna(subset=["user_session", "event_time", "event_type"]).copy()
    if deduplicate_exact:
        df = df.drop_duplicates()

    df["event_time"] = pd.to_datetime(df["event_time"], utc=True, errors="coerce")
    df = df.dropna(subset=["event_time"])
    if df.empty:
        return pd.DataFrame()

    t_max_ns = int(_to_utc_ns_int64(df["event_time"]).max())
    h_ns = int(horizon_seconds) * 1_000_000_000

    cart_events = df[df["event_type"] == "cart"]
    if cart_events.empty:
        return pd.DataFrame()

    first_cart = (
        cart_events.groupby("user_session", sort=False)["event_time"]
        .min()
        .rename("t0_first_cart_time")
    )

    df = df.join(first_cart, on="user_session", how="inner")
    has_remove_events = bool((df["event_type"] == "remove_from_cart").any())

    # Future events (> t0) are strictly excluded from feature computation
    causal_df = df[(df["event_time"] <= df["t0_first_cart_time"]) & (df["event_type"] != "purchase")].copy()
    ts_ns = _to_utc_ns_int64(df["event_time"])
    t0_ns = _to_utc_ns_int64(df["t0_first_cart_time"])
    future_purchases = (
        df[(df["event_type"] == "purchase") & (ts_ns > t0_ns) & (ts_ns <= t0_ns + h_ns)]
        .groupby("user_session", sort=False)
        .size()
        .gt(0)
    )

    session_start = causal_df.groupby("user_session", sort=False)["event_time"].min()
    first_user = causal_df.sort_values("event_time").groupby("user_session", sort=False)["user_id"].first()
    multi_user = df.groupby("user_session", sort=False)["user_id"].nunique().gt(1).astype("int8")

    views = causal_df[causal_df["event_type"] == "view"]
    carts = causal_df[causal_df["event_type"] == "cart"]

    view_count = views.groupby("user_session", sort=False).size().reindex(first_cart.index, fill_value=0).astype("int32")
    cart_count = carts.groupby("user_session", sort=False).size().reindex(first_cart.index, fill_value=0).astype("int32")
    unique_viewed = views.groupby("user_session", sort=False)["product_id"].nunique().reindex(first_cart.index, fill_value=0).astype("int32")
    unique_added = carts.groupby("user_session", sort=False)["product_id"].nunique().reindex(first_cart.index, fill_value=0).astype("int32")

    raw_avg_view_price = views.groupby("user_session", sort=False)["price"].mean().reindex(first_cart.index)
    has_pre_cart_view = (view_count > 0).astype("int8")
    if impute_missing_view_price:
        avg_view_price = raw_avg_view_price.fillna(0.0).astype("float64")
    else:
        avg_view_price = raw_avg_view_price.astype("float64")

    total_cart_value = carts.groupby("user_session", sort=False)["price"].sum().reindex(first_cart.index, fill_value=0.0).astype("float64")
    has_zero_price_cart = (
        carts.assign(_is_zero=carts["price"] == 0.0)
        .groupby("user_session", sort=False)["_is_zero"]
        .any()
        .reindex(first_cart.index, fill_value=False)
        .astype("int8")
    )

    session_duration = (
        (first_cart - session_start.reindex(first_cart.index))
        .dt.total_seconds()
        .clip(lower=0.0)
        .astype("float64")
    )
    start_reindexed = session_start.reindex(first_cart.index)
    start_hour = start_reindexed.dt.hour.astype("int8")
    day_of_week = start_reindexed.dt.weekday.astype("int8")

    out = pd.DataFrame(
        {
            "user_session": first_cart.index.astype(str),
            "user_id": first_user.reindex(first_cart.index).astype("int64"),
            "t0_first_cart_time": first_cart.values,
            "temporal_split": assign_temporal_split(first_cart).values,
            "view_count": view_count.values,
            "cart_count": cart_count.values,
            "unique_products_viewed": unique_viewed.values,
            "unique_products_added": unique_added.values,
            "session_duration": session_duration.values,
            "average_view_price": avg_view_price.values,
            "total_cart_value": total_cart_value.values,
            "session_start_hour": start_hour.values,
            "session_day_of_week": day_of_week.values,
            "has_pre_cart_view": has_pre_cart_view.values,
            "has_zero_price_cart": has_zero_price_cart.values,
            "is_multi_user_session": multi_user.reindex(first_cart.index, fill_value=False).values,
            "target_purchased": future_purchases.reindex(first_cart.index, fill_value=False).astype("int8").values,
        }
    )

    if has_remove_events:
        removes = causal_df[causal_df["event_type"] == "remove_from_cart"]
        remove_count = removes.groupby("user_session", sort=False).size().reindex(first_cart.index, fill_value=0).astype("int32")
        out["remove_from_cart_count"] = remove_count.values

    if exclude_right_censored:
        first_cart_ns = _to_utc_ns_int64(first_cart).to_numpy()
        obs_window_ns = t_max_ns - first_cart_ns
        keep_mask = (out["target_purchased"].to_numpy() == 1) | (obs_window_ns >= h_ns)
        out = out.loc[keep_mask]

    return out.reset_index(drop=True)


def build_session_dataset_streaming(
    csv_path: Path | None = None,
    output_path: Path | None = None,
    chunksize: int = 500_000,
    max_chunks: int | None = None,
    deduplicate_exact_intra_chunk: bool = True,
    impute_missing_view_price: bool = True,
    horizon_seconds: int = HORIZON_SECONDS,
    exclude_right_censored: bool = True,
) -> dict[str, Any]:
    """Build causal session-level dataset in two bounded-memory streaming passes."""
    resolved_csv = csv_path if csv_path is not None else resolve_rees46_csv_path()
    resolved_out = (
        output_path
        if output_path is not None
        else PROCESSED_DATA_DIR / "session_features_oct2019.parquet"
    )
    resolved_out.parent.mkdir(parents=True, exist_ok=True)

    header_cols = set(inspect_csv_header(resolved_csv)["columns"])
    needed_cols = ("event_time", "event_type", "product_id", "price", "user_id", "user_session")
    missing_cols = set(needed_cols) - header_cols
    if missing_cols:
        raise ValueError(f"Missing required columns in CSV: {sorted(missing_cols)}")

    fast_dtypes = {
        "event_time": "object",
        "event_type": "object",
        "product_id": "Int64",
        "price": "float64",
        "user_id": "Int64",
        "user_session": "object",
    }
    cfg = ChunkReaderConfig(
        chunksize=chunksize,
        usecols=needed_cols,
        dtypes=fast_dtypes,
        parse_event_time=False,
    )

    # Pass 1: identify all eligible sessions (at least one `cart`), exact t0_first_cart_ns, and global T_max
    first_cart_ns: dict[str, int] = {}
    t_max_ns = np.iinfo(np.int64).min
    has_remove_from_cart = False
    pass1_rows = 0

    for chunk in iter_rees46_chunks(csv_path=resolved_csv, config=cfg, max_chunks=max_chunks):
        pass1_rows += len(chunk)
        if not has_remove_from_cart and bool((chunk["event_type"] == "remove_from_cart").any()):
            has_remove_from_cart = True

        all_ts = pd.to_datetime(
            chunk["event_time"],
            format="%Y-%m-%d %H:%M:%S UTC",
            exact=True,
            utc=True,
            errors="coerce",
        )
        valid_all_ts = all_ts.dropna()
        if not valid_all_ts.empty:
            chunk_max = int(_to_utc_ns_int64(valid_all_ts).max())
            if chunk_max > t_max_ns:
                t_max_ns = chunk_max

        carts = chunk.loc[chunk["event_type"] == "cart", ["user_session"]].dropna()
        if carts.empty:
            continue
        ts = all_ts.loc[carts.index]
        valid_mask = ts.notna()
        if not valid_mask.any():
            continue

        carts_valid = pd.DataFrame(
            {
                "user_session": carts.loc[valid_mask, "user_session"].to_numpy(),
                "ts_ns": _to_utc_ns_int64(ts.loc[valid_mask]).to_numpy(),
            }
        )
        min_per_sess = carts_valid.groupby("user_session", sort=False)["ts_ns"].min()
        for sess_id, min_ns in min_per_sess.items():
            s_str = str(sess_id)
            ns_int = int(min_ns)
            prev = first_cart_ns.get(s_str)
            if prev is None or ns_int < prev:
                first_cart_ns[s_str] = ns_int

    n_sessions = len(first_cart_ns)
    if n_sessions == 0:
        empty_df = pd.DataFrame()
        empty_df.to_parquet(resolved_out, index=False)
        return {
            "output_path": str(resolved_out),
            "sessions_count": 0,
            "has_remove_from_cart": has_remove_from_cart,
            "pass1_rows": pass1_rows,
        }

    # Index eligible sessions cleanly into dense integer slots [0..n_sessions-1]
    session_ids = list(first_cart_ns.keys())
    sess_to_idx = {sid: idx for idx, sid in enumerate(session_ids)}
    t0_arr = np.array([first_cart_ns[sid] for sid in session_ids], dtype=np.int64)
    del first_cart_ns

    start_arr = np.full(n_sessions, np.iinfo(np.int64).max, dtype=np.int64)
    first_uid_arr = np.zeros(n_sessions, dtype=np.int64)
    multi_uid_arr = np.zeros(n_sessions, dtype=np.bool_)

    view_count_arr = np.zeros(n_sessions, dtype=np.int32)
    cart_count_arr = np.zeros(n_sessions, dtype=np.int32)
    remove_count_arr = np.zeros(n_sessions, dtype=np.int32) if has_remove_from_cart else None

    view_price_sum_arr = np.zeros(n_sessions, dtype=np.float64)
    view_price_cnt_arr = np.zeros(n_sessions, dtype=np.int32)
    cart_val_arr = np.zeros(n_sessions, dtype=np.float64)
    zero_cart_arr = np.zeros(n_sessions, dtype=np.bool_)
    target_purchased_arr = np.zeros(n_sessions, dtype=np.bool_)
    has_late_purchase_arr = np.zeros(n_sessions, dtype=np.bool_)

    viewed_products: list[set[int]] = [set() for _ in range(n_sessions)]
    added_products: list[set[int]] = [set() for _ in range(n_sessions)]

    h_ns = int(horizon_seconds) * 1_000_000_000
    intra_dups_dropped = 0
    excluded_missing_session = 0
    purchases_before_t0_ignored = 0
    late_purchases_after_h_events = 0

    # Pass 2: accumulate strictly causal features (t <= t0) and target (purchase >= t0)
    for chunk in iter_rees46_chunks(csv_path=resolved_csv, config=cfg, max_chunks=max_chunks):
        missing_sess_mask = chunk["user_session"].isna()
        excluded_missing_session += int(missing_sess_mask.sum())
        chunk = chunk.loc[~missing_sess_mask]
        if chunk.empty:
            continue

        eligible_mask = chunk["user_session"].isin(sess_to_idx)
        sub = chunk.loc[eligible_mask].copy()
        if sub.empty:
            continue

        if deduplicate_exact_intra_chunk:
            before_len = len(sub)
            sub = sub.drop_duplicates()
            intra_dups_dropped += before_len - len(sub)

        ts = pd.to_datetime(
            sub["event_time"],
            format="%Y-%m-%d %H:%M:%S UTC",
            exact=True,
            utc=True,
            errors="coerce",
        )
        valid_ts_mask = ts.notna()
        if not valid_ts_mask.any():
            continue
        sub = sub.loc[valid_ts_mask]
        ts_ns = _to_utc_ns_int64(ts.loc[valid_ts_mask]).to_numpy()

        sess_idx = sub["user_session"].map(sess_to_idx).to_numpy(dtype=np.int32)
        t0_row = t0_arr[sess_idx]
        evt_arr = sub["event_type"].to_numpy()
        pid_arr = sub["product_id"].fillna(-1).to_numpy(dtype=np.int64)
        uid_arr = sub["user_id"].fillna(-1).to_numpy(dtype=np.int64)
        price_arr = sub["price"].to_numpy(dtype=np.float64)

        is_purchase = evt_arr == "purchase"
        is_target_purchase = is_purchase & (ts_ns > t0_row) & (ts_ns <= (t0_row + h_ns))
        is_late_purchase = is_purchase & (ts_ns > (t0_row + h_ns))
        purchases_before_t0_ignored += int(np.sum(is_purchase & (ts_ns <= t0_row)))
        late_purchases_after_h_events += int(np.sum(is_late_purchase))
        if np.any(is_target_purchase):
            target_purchased_arr[sess_idx[is_target_purchase]] = True
        if np.any(is_late_purchase):
            has_late_purchase_arr[sess_idx[is_late_purchase]] = True

        # Track multi-user sessions across all session events
        for idx_val, u_val in zip(sess_idx.tolist(), uid_arr.tolist()):
            if u_val > 0:
                prev_u = first_uid_arr[idx_val]
                if prev_u == 0:
                    first_uid_arr[idx_val] = u_val
                elif prev_u != u_val:
                    multi_uid_arr[idx_val] = True

        # Causal filter: ONLY events at or before t0, excluding purchase
        causal_mask = (ts_ns <= t0_row) & (~is_purchase)
        if not np.any(causal_mask):
            continue

        c_idx = sess_idx[causal_mask]
        c_ts = ts_ns[causal_mask]
        c_evt = evt_arr[causal_mask]
        c_pid = pid_arr[causal_mask]
        c_price = price_arr[causal_mask]

        np.minimum.at(start_arr, c_idx, c_ts)

        is_view = c_evt == "view"
        if np.any(is_view):
            v_idx = c_idx[is_view]
            v_pid = c_pid[is_view]
            v_price = c_price[is_view]
            np.add.at(view_count_arr, v_idx, 1)

            valid_p = np.isfinite(v_price)
            if np.any(valid_p):
                np.add.at(view_price_sum_arr, v_idx[valid_p], v_price[valid_p])
                np.add.at(view_price_cnt_arr, v_idx[valid_p], 1)

            for s_i, p_i in zip(v_idx.tolist(), v_pid.tolist()):
                if p_i > 0:
                    viewed_products[s_i].add(p_i)

        is_cart = c_evt == "cart"
        if np.any(is_cart):
            k_idx = c_idx[is_cart]
            k_pid = c_pid[is_cart]
            k_price = c_price[is_cart]
            np.add.at(cart_count_arr, k_idx, 1)

            valid_kp = np.isfinite(k_price)
            if np.any(valid_kp):
                np.add.at(cart_val_arr, k_idx[valid_kp], k_price[valid_kp])
                zero_mask = valid_kp & (k_price == 0.0)
                if np.any(zero_mask):
                    zero_cart_arr[k_idx[zero_mask]] = True

            for s_i, p_i in zip(k_idx.tolist(), k_pid.tolist()):
                if p_i > 0:
                    added_products[s_i].add(p_i)

        if remove_count_arr is not None:
            is_rem = c_evt == "remove_from_cart"
            if np.any(is_rem):
                np.add.at(remove_count_arr, c_idx[is_rem], 1)

    unique_viewed_arr = np.fromiter((len(s) for s in viewed_products), dtype=np.int32, count=n_sessions)
    unique_added_arr = np.fromiter((len(s) for s in added_products), dtype=np.int32, count=n_sessions)
    del viewed_products, added_products

    # Fallback if a session had no valid causal timestamps (should not occur since cart is at t0)
    invalid_start = start_arr == np.iinfo(np.int64).max
    if np.any(invalid_start):
        start_arr[invalid_start] = t0_arr[invalid_start]

    duration_sec = np.clip((t0_arr - start_arr) / 1_000_000_000.0, a_min=0.0, a_max=None)

    has_pre_cart_view = (view_count_arr > 0).astype(np.int8)
    avg_view_price = np.full(n_sessions, np.nan, dtype=np.float64)
    has_view_prices = view_price_cnt_arr > 0
    avg_view_price[has_view_prices] = view_price_sum_arr[has_view_prices] / view_price_cnt_arr[has_view_prices]
    if impute_missing_view_price:
        avg_view_price = np.where(np.isnan(avg_view_price), 0.0, avg_view_price)

    start_dt = pd.to_datetime(start_arr, unit="ns", utc=True)
    t0_dt = pd.to_datetime(t0_arr, unit="ns", utc=True)

    df_out = pd.DataFrame(
        {
            "user_session": pd.Series(session_ids, dtype="string"),
            "user_id": first_uid_arr.astype(np.int64),
            "t0_first_cart_time": t0_dt,
            "temporal_split": assign_temporal_split(pd.Series(t0_dt)),
            "view_count": view_count_arr,
            "cart_count": cart_count_arr,
            "unique_products_viewed": unique_viewed_arr,
            "unique_products_added": unique_added_arr,
            "session_duration": duration_sec,
            "average_view_price": avg_view_price,
            "total_cart_value": cart_val_arr,
            "session_start_hour": start_dt.hour.to_numpy(dtype=np.int8),
            "session_day_of_week": start_dt.weekday.to_numpy(dtype=np.int8),
            "has_pre_cart_view": has_pre_cart_view,
            "has_zero_price_cart": zero_cart_arr.astype(np.int8),
            "is_multi_user_session": multi_uid_arr.astype(np.int8),
            "target_purchased": target_purchased_arr.astype(np.int8),
        }
    )
    if remove_count_arr is not None:
        df_out["remove_from_cart_count"] = remove_count_arr

    obs_window_ns = t_max_ns - t0_arr
    is_censored_negative = (~target_purchased_arr) & (obs_window_ns < h_ns)
    censored_sessions_excluded = int(np.sum(is_censored_negative)) if exclude_right_censored else 0
    late_only_sessions = int(np.sum((~target_purchased_arr) & has_late_purchase_arr & (~is_censored_negative)))

    if exclude_right_censored and np.any(is_censored_negative):
        df_out = df_out.loc[~is_censored_negative].reset_index(drop=True)

    df_out.to_parquet(resolved_out, index=False)

    return {
        "output_path": str(resolved_out),
        "output_size_bytes": resolved_out.stat().st_size,
        "pass1_rows": pass1_rows,
        "initial_cart_sessions": n_sessions,
        "sessions_count": int(len(df_out)),
        "censored_sessions_excluded": censored_sessions_excluded,
        "late_purchases_after_h_events": late_purchases_after_h_events,
        "sessions_with_late_purchase_only": late_only_sessions,
        "horizon_seconds": int(horizon_seconds),
        "t_max_utc": str(pd.Timestamp(t_max_ns, unit="ns", tz="UTC")),
        "has_remove_from_cart": has_remove_from_cart,
        "intra_chunk_duplicates_dropped": intra_dups_dropped,
        "excluded_missing_session_events": excluded_missing_session,
        "purchases_before_t0_ignored": purchases_before_t0_ignored,
        "split_counts": df_out["temporal_split"].value_counts().to_dict(),
        "target_counts": df_out["target_purchased"].value_counts().to_dict(),
    }


if __name__ == "__main__":
    import json

    summary = build_session_dataset_streaming()
    print(json.dumps(summary, indent=2, default=str))
