"""Streaming analysis of cart -> purchase delays and horizon H calibration (Ticket A1).

Computes exact delays between the first `cart` event (t0) and the first subsequent
`purchase` event in the same `user_session` without loading the full CSV into memory.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from analytics.src.chunk_reader import ChunkReaderConfig, iter_rees46_chunks, resolve_rees46_csv_path
from analytics.src.dataset_config import PROCESSED_DATA_DIR, REPORTS_DIR, inspect_csv_header

CANDIDATE_HORIZONS_SECONDS: tuple[tuple[str, int], ...] = (
    ("5m", 5 * 60),
    ("10m", 10 * 60),
    ("15m", 15 * 60),
    ("30m", 30 * 60),
    ("45m", 45 * 60),
    ("1h", 3600),
    ("2h", 2 * 3600),
    ("3h", 3 * 3600),
    ("6h", 6 * 3600),
    ("12h", 12 * 3600),
    ("24h", 24 * 3600),
    ("48h", 48 * 3600),
    ("72h", 72 * 3600),
)

DELAY_BUCKETS: tuple[tuple[str, float, float], ...] = (
    ("[0s, 1m)", 0.0, 60.0),
    ("[1m, 5m)", 60.0, 300.0),
    ("[5m, 10m)", 300.0, 600.0),
    ("[10m, 15m)", 600.0, 900.0),
    ("[15m, 30m)", 900.0, 1800.0),
    ("[30m, 1h)", 1800.0, 3600.0),
    ("[1h, 2h)", 3600.0, 7200.0),
    ("[2h, 6h)", 7200.0, 21600.0),
    ("[6h, 12h)", 21600.0, 43200.0),
    ("[12h, 24h)", 43200.0, 86400.0),
    ("[24h, 48h)", 86400.0, 172800.0),
    (">= 48h", 172800.0, float("inf")),
)


@dataclass(frozen=True)
class DelayAnalysisConfig:
    """Configuration for cart -> purchase delay analysis."""

    chunksize: int = 500_000
    max_chunks: int | None = None
    deduplicate_exact_intra_chunk: bool = True


def _to_utc_ns_int64(ts: pd.Series) -> pd.Series:
    """Convert a UTC datetime Series to int64 epoch nanoseconds on both pandas 2.x and 3.x."""
    if hasattr(ts.dt, "as_unit"):
        return ts.dt.as_unit("ns").astype("int64")
    return ts.astype("datetime64[ns, UTC]").astype("int64")


def _parse_event_time_ns(series: pd.Series) -> pd.Series:
    """Parse UTC timestamps into nullable datetime64[ns, UTC], coercing invalid values to NaT."""
    ts = pd.to_datetime(
        series,
        format="%Y-%m-%d %H:%M:%S UTC",
        exact=True,
        utc=True,
        errors="coerce",
    )
    if ts.isna().any() and series.notna().any():
        # Fallback for ISO-8601 or non-standard valid timestamps in synthetic tests
        missing_mask = ts.isna() & series.notna()
        if missing_mask.any():
            fallback = pd.to_datetime(series[missing_mask], utc=True, errors="coerce")
            ts.loc[missing_mask] = fallback
    if hasattr(ts.dt, "as_unit"):
        ts = ts.dt.as_unit("ns")
    return ts


def summarize_session_delays(
    sessions_df: pd.DataFrame,
    t_max_ns: int,
    horizons: tuple[tuple[str, int], ...] = CANDIDATE_HORIZONS_SECONDS,
    extra_metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compute statistical summary, delay distribution, and horizon H comparison table."""
    total_cart_sessions = int(len(sessions_df))
    if total_cart_sessions == 0:
        return {
            "total_cart_sessions": 0,
            "sessions_with_post_cart_purchase": 0,
            "sessions_without_post_cart_purchase": 0,
            "sessions_with_pre_cart_purchase_only": 0,
            "sessions_at_t0_purchase": 0,
            "multi_user_cart_sessions": 0,
            "delay_stats_seconds": {},
            "delay_buckets": [],
            "horizon_comparison": [],
            "metadata": extra_metadata or {},
        }

    has_post = sessions_df["has_post_cart_purchase"].to_numpy(dtype=bool)
    deltas = sessions_df.loc[has_post, "delta_t_seconds"].to_numpy(dtype=np.float64)
    obs_windows = (t_max_ns - sessions_df["t0_ns"].to_numpy(dtype=np.int64)) / 1e9

    n_post = int(has_post.sum())
    n_no_post = total_cart_sessions - n_post
    n_pre_only = int((~has_post & sessions_df["has_pre_cart_purchase"].to_numpy(dtype=bool)).sum())
    n_at_t0 = int((has_post & (sessions_df["delta_t_seconds"].to_numpy(dtype=np.float64) == 0.0)).sum())
    n_multi_user = int(sessions_df["is_multi_user_session"].to_numpy(dtype=bool).sum())

    if deltas.size > 0:
        delay_stats = {
            "count": int(deltas.size),
            "mean_sec": float(np.mean(deltas)),
            "std_sec": float(np.std(deltas)),
            "min_sec": float(np.min(deltas)),
            "p25_sec": float(np.percentile(deltas, 25)),
            "p50_median_sec": float(np.percentile(deltas, 50)),
            "p75_sec": float(np.percentile(deltas, 75)),
            "p90_sec": float(np.percentile(deltas, 90)),
            "p95_sec": float(np.percentile(deltas, 95)),
            "p99_sec": float(np.percentile(deltas, 99)),
            "max_sec": float(np.max(deltas)),
        }
    else:
        delay_stats = {}

    bucket_rows: list[dict[str, Any]] = []
    cum_count = 0
    for label, low, high in DELAY_BUCKETS:
        if np.isinf(high):
            cnt = int(np.sum(deltas >= low))
        else:
            cnt = int(np.sum((deltas >= low) & (deltas < high)))
        cum_count += cnt
        bucket_rows.append(
            {
                "bucket": label,
                "count": cnt,
                "pct_of_conversions": (cnt / n_post * 100.0) if n_post > 0 else 0.0,
                "cumulative_count": cum_count,
                "cumulative_pct_of_conversions": (cum_count / n_post * 100.0) if n_post > 0 else 0.0,
            }
        )

    all_deltas = sessions_df["delta_t_seconds"].to_numpy(dtype=np.float64)
    horizon_rows: list[dict[str, Any]] = []
    for label, h_sec in horizons:
        sufficiently_observed = obs_windows >= float(h_sec)
        censored_mask = (~sufficiently_observed) & (~has_post)

        # Within all sessions
        converted_within_h_all = has_post & (all_deltas <= float(h_sec))
        n_conv_h_all = int(converted_within_h_all.sum())

        # Strictly on sufficiently observed sessions (t0 <= T_max - H) to eliminate right-censoring bias
        n_obs_h = int(sufficiently_observed.sum())
        n_censored_h = int(censored_mask.sum())
        n_insufficient_obs_total = total_cart_sessions - n_obs_h

        obs_converted_within_h = int((sufficiently_observed & converted_within_h_all).sum())
        obs_post_cart_total = int((sufficiently_observed & has_post).sum())
        obs_abandons_within_h = n_obs_h - obs_converted_within_h

        horizon_rows.append(
            {
                "horizon_label": label,
                "horizon_seconds": h_sec,
                "horizon_minutes": h_sec / 60.0,
                "total_sessions": total_cart_sessions,
                "sufficiently_observed_sessions": n_obs_h,
                "insufficiently_observed_sessions": n_insufficient_obs_total,
                "right_censored_unconverted_sessions": n_censored_h,
                "pct_sufficiently_observed": (n_obs_h / total_cart_sessions * 100.0),
                "converted_within_h_all": n_conv_h_all,
                "pct_of_all_conversions_captured": (n_conv_h_all / n_post * 100.0) if n_post > 0 else 0.0,
                "conversion_rate_sufficiently_observed_pct": (obs_converted_within_h / n_obs_h * 100.0) if n_obs_h > 0 else 0.0,
                "abandon_rate_sufficiently_observed_pct": (obs_abandons_within_h / n_obs_h * 100.0) if n_obs_h > 0 else 0.0,
                "pct_conversions_captured_on_observed_sessions": (
                    (obs_converted_within_h / obs_post_cart_total * 100.0) if obs_post_cart_total > 0 else 0.0
                ),
            }
        )

    return {
        "total_cart_sessions": total_cart_sessions,
        "sessions_with_post_cart_purchase": n_post,
        "sessions_without_post_cart_purchase": n_no_post,
        "sessions_with_pre_cart_purchase_only": n_pre_only,
        "sessions_at_t0_purchase": n_at_t0,
        "multi_user_cart_sessions": n_multi_user,
        "t_max_utc": str(pd.Timestamp(t_max_ns, unit="ns", tz="UTC")),
        "delay_stats_seconds": delay_stats,
        "delay_buckets": bucket_rows,
        "horizon_comparison": horizon_rows,
        "metadata": extra_metadata or {},
    }


def compute_cart_purchase_delays_from_events(
    events_df: pd.DataFrame,
    deduplicate_exact: bool = True,
    horizons: tuple[tuple[str, int], ...] = CANDIDATE_HORIZONS_SECONDS,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Compute per-session cart -> purchase delays from an in-memory DataFrame (for unit tests)."""
    required_cols = {"event_time", "event_type", "user_id", "user_session"}
    missing = required_cols - set(events_df.columns)
    if missing:
        raise ValueError(f"Missing required columns: {sorted(missing)}")

    total_rows = len(events_df)
    df = events_df.dropna(subset=["user_session", "event_type"]).copy()
    missing_session_rows = total_rows - len(df)

    df["event_time_parsed"] = _parse_event_time_ns(df["event_time"])
    invalid_ts_rows = int(df["event_time_parsed"].isna().sum())
    df = df.dropna(subset=["event_time_parsed"])

    if deduplicate_exact:
        before_dedup = len(df)
        df = df.drop_duplicates()
        dups_dropped = before_dedup - len(df)
    else:
        dups_dropped = 0

    if df.empty:
        empty = pd.DataFrame(
            columns=[
                "user_session",
                "first_cart_user_id",
                "t0_ns",
                "first_post_purchase_ns",
                "delta_t_seconds",
                "has_post_cart_purchase",
                "has_pre_cart_purchase",
                "is_multi_user_session",
                "purchase_different_user_than_cart",
            ]
        )
        return empty, summarize_session_delays(empty, t_max_ns=0, horizons=horizons)

    t_max_ns = int(_to_utc_ns_int64(df["event_time_parsed"]).max())
    carts = df[df["event_type"] == "cart"]
    if carts.empty:
        empty = pd.DataFrame(
            columns=[
                "user_session",
                "first_cart_user_id",
                "t0_ns",
                "first_post_purchase_ns",
                "delta_t_seconds",
                "has_post_cart_purchase",
                "has_pre_cart_purchase",
                "is_multi_user_session",
                "purchase_different_user_than_cart",
            ]
        )
        return empty, summarize_session_delays(empty, t_max_ns=t_max_ns, horizons=horizons)

    carts_sorted = carts.sort_values("event_time_parsed")
    first_carts = carts_sorted.groupby("user_session", sort=False).first()
    t0_series = _to_utc_ns_int64(first_carts["event_time_parsed"])
    first_cart_uid = first_carts["user_id"]

    df_cart_sessions = df.join(t0_series.rename("t0_ns"), on="user_session", how="inner")
    df_cart_sessions["ts_ns"] = _to_utc_ns_int64(df_cart_sessions["event_time_parsed"])

    multi_user = df_cart_sessions.groupby("user_session", sort=False)["user_id"].nunique().gt(1)

    purchases = df_cart_sessions[df_cart_sessions["event_type"] == "purchase"]
    pre_purchases = (
        purchases[purchases["ts_ns"] < purchases["t0_ns"]]
        .groupby("user_session", sort=False)
        .size()
        .gt(0)
    )

    post_purchases = purchases[purchases["ts_ns"] >= purchases["t0_ns"]].sort_values("ts_ns")
    first_post = post_purchases.groupby("user_session", sort=False).first()

    sess_index = t0_series.index
    post_ns = first_post["ts_ns"].reindex(sess_index)
    post_uid = first_post["user_id"].reindex(sess_index)
    has_post = post_ns.notna()

    delta_t = pd.Series(np.nan, index=sess_index, dtype="float64")
    delta_t.loc[has_post] = (post_ns.loc[has_post].astype("int64") - t0_series.loc[has_post]) / 1e9

    diff_uid = pd.Series(False, index=sess_index, dtype=bool)
    valid_uid_mask = has_post & post_uid.notna() & first_cart_uid.notna()
    diff_uid.loc[valid_uid_mask] = (
        post_uid.loc[valid_uid_mask].astype("int64") != first_cart_uid.loc[valid_uid_mask].astype("int64")
    )

    sessions_df = pd.DataFrame(
        {
            "user_session": sess_index.astype(str),
            "first_cart_user_id": first_cart_uid.reindex(sess_index).fillna(-1).astype("int64").to_numpy(),
            "t0_ns": t0_series.to_numpy(dtype=np.int64),
            "first_post_purchase_ns": post_ns.fillna(-1).astype("int64").to_numpy(),
            "delta_t_seconds": delta_t.to_numpy(dtype=np.float64),
            "has_post_cart_purchase": has_post.to_numpy(dtype=bool),
            "has_pre_cart_purchase": pre_purchases.reindex(sess_index, fill_value=False).to_numpy(dtype=bool),
            "is_multi_user_session": multi_user.reindex(sess_index, fill_value=False).to_numpy(dtype=bool),
            "purchase_different_user_than_cart": diff_uid.to_numpy(dtype=bool),
        }
    )

    meta = {
        "total_rows": total_rows,
        "missing_session_or_type_rows": missing_session_rows,
        "invalid_timestamp_rows": invalid_ts_rows,
        "intra_duplicates_dropped": dups_dropped,
    }
    summary = summarize_session_delays(sessions_df, t_max_ns=t_max_ns, horizons=horizons, extra_metadata=meta)
    return sessions_df, summary


def analyze_cart_purchase_delays_streaming(
    csv_path: Path | None = None,
    config: DelayAnalysisConfig | None = None,
    output_parquet_path: Path | None = None,
) -> dict[str, Any]:
    """Run two-pass bounded-memory streaming analysis of cart -> purchase delays on REES46."""
    cfg = config if config is not None else DelayAnalysisConfig()
    resolved_csv = csv_path if csv_path is not None else resolve_rees46_csv_path()

    header_cols = set(inspect_csv_header(resolved_csv)["columns"])
    needed_cols = ("event_time", "event_type", "user_id", "user_session")
    missing_cols = set(needed_cols) - header_cols
    if missing_cols:
        raise ValueError(f"Missing required columns in CSV: {sorted(missing_cols)}")

    fast_dtypes = {
        "event_time": "object",
        "event_type": "object",
        "user_id": "Int64",
        "user_session": "object",
    }
    reader_cfg = ChunkReaderConfig(
        chunksize=cfg.chunksize,
        usecols=needed_cols,
        dtypes=fast_dtypes,
        parse_event_time=False,
    )

    # Pass 1: identify t0 = first cart timestamp per user_session and global T_max
    first_cart_ns: dict[str, int] = {}
    t_max_ns = np.iinfo(np.int64).min
    pass1_rows = 0
    invalid_ts_rows = 0
    missing_session_rows = 0

    for chunk in iter_rees46_chunks(csv_path=resolved_csv, config=reader_cfg, max_chunks=cfg.max_chunks):
        pass1_rows += len(chunk)
        missing_mask = chunk["user_session"].isna() | chunk["event_type"].isna()
        missing_session_rows += int(missing_mask.sum())

        ts = _parse_event_time_ns(chunk["event_time"])
        invalid_mask = ts.isna() & chunk["event_time"].notna()
        invalid_ts_rows += int(invalid_mask.sum())

        valid_ts = ts.dropna()
        if not valid_ts.empty:
            chunk_max = int(_to_utc_ns_int64(valid_ts).max())
            if chunk_max > t_max_ns:
                t_max_ns = chunk_max

        cart_mask = (chunk["event_type"] == "cart") & (~missing_mask) & ts.notna()
        if not cart_mask.any():
            continue

        carts_valid = pd.DataFrame(
            {
                "user_session": chunk.loc[cart_mask, "user_session"].to_numpy(),
                "ts_ns": _to_utc_ns_int64(ts.loc[cart_mask]).to_numpy(),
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
        return summarize_session_delays(pd.DataFrame(), t_max_ns=0)

    session_ids = list(first_cart_ns.keys())
    sess_index = pd.Index(session_ids)
    t0_arr = np.array([first_cart_ns[sid] for sid in session_ids], dtype=np.int64)
    del first_cart_ns

    inf_ns = np.iinfo(np.int64).max
    first_post_purchase_ns = np.full(n_sessions, inf_ns, dtype=np.int64)
    first_post_purchase_uid = np.full(n_sessions, -1, dtype=np.int64)
    first_cart_uid = np.full(n_sessions, -1, dtype=np.int64)
    has_pre_purchase = np.zeros(n_sessions, dtype=bool)
    multi_user_arr = np.zeros(n_sessions, dtype=bool)
    seen_uid_arr = np.full(n_sessions, -1, dtype=np.int64)

    intra_dups_dropped = 0
    purchases_before_t0_events = 0
    purchases_post_t0_events = 0

    # Pass 2: scan all events belonging to eligible cart sessions using fast Cython indexer
    for chunk in iter_rees46_chunks(csv_path=resolved_csv, config=reader_cfg, max_chunks=cfg.max_chunks):
        chunk = chunk.dropna(subset=["user_session", "event_type"])
        if chunk.empty:
            continue

        raw_idx = sess_index.get_indexer(chunk["user_session"].to_numpy())
        in_scope = raw_idx >= 0
        if not in_scope.any():
            continue

        sub = chunk.iloc[in_scope]
        idx_arr = raw_idx[in_scope]

        if cfg.deduplicate_exact_intra_chunk:
            before = len(sub)
            dedup_mask = ~sub.duplicated()
            sub = sub.iloc[dedup_mask.to_numpy()]
            idx_arr = idx_arr[dedup_mask.to_numpy()]
            intra_dups_dropped += before - len(sub)

        ts = _parse_event_time_ns(sub["event_time"])
        valid_ts_mask = ts.notna().to_numpy()
        if not valid_ts_mask.any():
            continue

        sub = sub.iloc[valid_ts_mask]
        idx_arr = idx_arr[valid_ts_mask]
        ts_arr = _to_utc_ns_int64(ts.iloc[valid_ts_mask]).to_numpy()
        ev_arr = sub["event_type"].to_numpy()
        uid_arr = sub["user_id"].fillna(-1).astype("int64").to_numpy()
        t0_sub = t0_arr[idx_arr]

        # Vectorized multi-user session tracking
        valid_uid_mask = uid_arr >= 0
        if valid_uid_mask.any():
            v_idx = idx_arr[valid_uid_mask]
            v_uid = uid_arr[valid_uid_mask]
            # First time seen
            unseen = seen_uid_arr[v_idx] == -1
            if unseen.any():
                # In case the same session appears multiple times in this chunk, assign first
                u_df = pd.DataFrame({"idx": v_idx[unseen], "uid": v_uid[unseen]}).drop_duplicates("idx")
                seen_uid_arr[u_df["idx"].to_numpy()] = u_df["uid"].to_numpy()
            # Check mismatch against seen_uid_arr
            mismatch = seen_uid_arr[v_idx] != v_uid
            if mismatch.any():
                multi_user_arr[v_idx[mismatch]] = True

        # Vectorized first cart user_id at t0
        cart_t0_mask = (ev_arr == "cart") & (ts_arr == t0_sub) & (uid_arr >= 0)
        if cart_t0_mask.any():
            c_idx = idx_arr[cart_t0_mask]
            need_uid = first_cart_uid[c_idx] == -1
            if need_uid.any():
                c_df = pd.DataFrame({"idx": c_idx[need_uid], "uid": uid_arr[cart_t0_mask][need_uid]}).drop_duplicates("idx")
                first_cart_uid[c_df["idx"].to_numpy()] = c_df["uid"].to_numpy()

        # Vectorized purchase tracking (pre-t0 vs post-t0)
        purch_mask = ev_arr == "purchase"
        if purch_mask.any():
            p_idx = idx_arr[purch_mask]
            p_ts = ts_arr[purch_mask]
            p_t0 = t0_sub[purch_mask]
            p_uid = uid_arr[purch_mask]

            pre_mask = p_ts < p_t0
            if pre_mask.any():
                has_pre_purchase[p_idx[pre_mask]] = True
                purchases_before_t0_events += int(pre_mask.sum())

            post_mask = ~pre_mask
            if post_mask.any():
                purchases_post_t0_events += int(post_mask.sum())
                post_df = pd.DataFrame(
                    {"idx": p_idx[post_mask], "ts": p_ts[post_mask], "uid": p_uid[post_mask]}
                ).sort_values("ts").drop_duplicates("idx")
                pp_idx = post_df["idx"].to_numpy()
                pp_ts = post_df["ts"].to_numpy()
                pp_uid = post_df["uid"].to_numpy()
                better = pp_ts < first_post_purchase_ns[pp_idx]
                if better.any():
                    b_idx = pp_idx[better]
                    first_post_purchase_ns[b_idx] = pp_ts[better]
                    first_post_purchase_uid[b_idx] = pp_uid[better]

    has_post = first_post_purchase_ns < inf_ns
    delta_t_sec = np.full(n_sessions, np.nan, dtype=np.float64)
    delta_t_sec[has_post] = (first_post_purchase_ns[has_post] - t0_arr[has_post]) / 1e9

    diff_uid = (
        has_post
        & (first_post_purchase_uid >= 0)
        & (first_cart_uid >= 0)
        & (first_post_purchase_uid != first_cart_uid)
    )

    sessions_df = pd.DataFrame(
        {
            "user_session": pd.Series(session_ids, dtype="string"),
            "first_cart_user_id": first_cart_uid,
            "t0_ns": t0_arr,
            "first_post_purchase_ns": np.where(has_post, first_post_purchase_ns, -1),
            "delta_t_seconds": delta_t_sec,
            "has_post_cart_purchase": has_post,
            "has_pre_cart_purchase": has_pre_purchase,
            "is_multi_user_session": multi_user_arr,
            "purchase_different_user_than_cart": diff_uid,
        }
    )

    if output_parquet_path is not None:
        output_parquet_path.parent.mkdir(parents=True, exist_ok=True)
        sessions_df.to_parquet(output_parquet_path, index=False)

    meta = {
        "csv_path": str(resolved_csv),
        "pass1_rows": pass1_rows,
        "missing_session_or_type_rows": missing_session_rows,
        "invalid_timestamp_rows": invalid_ts_rows,
        "intra_chunk_duplicates_dropped": intra_dups_dropped,
        "purchases_before_t0_events": purchases_before_t0_events,
        "purchases_post_t0_events": purchases_post_t0_events,
        "purchase_different_user_than_cart_sessions": int(diff_uid.sum()),
    }
    return summarize_session_delays(sessions_df, t_max_ns=t_max_ns, extra_metadata=meta)


def generate_delay_charts(
    sessions_parquet_path: Path,
    summary: dict[str, Any],
    output_dir: Path | None = None,
) -> list[Path]:
    """Generate diagnostic plots for cart -> purchase delay distribution and horizon H."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    out_dir = output_dir if output_dir is not None else REPORTS_DIR / "figures"
    out_dir.mkdir(parents=True, exist_ok=True)

    df = pd.read_parquet(sessions_parquet_path)
    deltas_min = df.loc[df["has_post_cart_purchase"], "delta_t_seconds"].to_numpy() / 60.0

    # Chart 1: Delay distribution by bucket + cumulative conversion %
    buckets = summary["delay_buckets"]
    labels = [b["bucket"] for b in buckets]
    pcts = [b["pct_of_conversions"] for b in buckets]
    cum_pcts = [b["cumulative_pct_of_conversions"] for b in buckets]

    fig, ax1 = plt.subplots(figsize=(12, 5.5))
    x = np.arange(len(labels))
    ax1.bar(x, pcts, color="#2563EB", alpha=0.8, label="% conversions dans la tranche")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, rotation=30, ha="right")
    ax1.set_ylabel("Part des conversions (%)", color="#2563EB")
    ax1.set_title("Distribution des délais cart -> purchase (sessions converties)")

    ax2 = ax1.twinx()
    ax2.plot(x, cum_pcts, color="#DC2626", marker="o", linewidth=2, label="Cumul (%)")
    ax2.set_ylabel("Cumul des conversions (%)", color="#DC2626")
    ax2.set_ylim(0, 105)

    fig.tight_layout()
    chart1_path = out_dir / "cart_purchase_delay_distribution.png"
    fig.savefig(chart1_path, dpi=150)
    plt.close(fig)

    # Chart 2: Horizon H trade-off (conversion coverage vs right-censoring)
    h_rows = summary["horizon_comparison"]
    h_labels = [r["horizon_label"] for r in h_rows]
    captured = [r["pct_of_all_conversions_captured"] for r in h_rows]
    observed_pct = [r["pct_sufficiently_observed"] for r in h_rows]

    fig, ax = plt.subplots(figsize=(11, 5))
    hx = np.arange(len(h_labels))
    ax.plot(hx, captured, marker="o", linewidth=2.2, color="#059669", label="% des conversions totales capturées dans H")
    ax.plot(hx, observed_pct, marker="s", linewidth=2.0, linestyle="--", color="#7C3AED", label="% des sessions suffisamment observées (non censurées)")
    ax.set_xticks(hx)
    ax.set_xticklabels(h_labels, rotation=25, ha="right")
    ax.set_ylabel("Pourcentage (%)")
    ax.set_ylim(0, 105)
    ax.set_title("Arbitrage de la fenêtre H : couverture des achats vs censure à droite")
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    chart2_path = out_dir / "cart_purchase_horizon_tradeoff.png"
    fig.savefig(chart2_path, dpi=150)
    plt.close(fig)

    # Chart 3: Zoom histogram on 0-60 minutes with P50, P75, P90 markers
    fig, ax = plt.subplots(figsize=(10, 4.8))
    deltas_60 = deltas_min[deltas_min <= 60.0]
    ax.hist(deltas_60, bins=60, color="#0284C7", alpha=0.75, edgecolor="white")
    stats = summary["delay_stats_seconds"]
    for p_key, color, lbl in (
        ("p50_median_sec", "#16A34A", "P50 (Médiane)"),
        ("p75_sec", "#D97706", "P75"),
        ("p90_sec", "#DC2626", "P90"),
    ):
        val_min = stats[p_key] / 60.0
        if val_min <= 60.0:
            ax.axvline(val_min, color=color, linestyle="--", linewidth=1.8, label=f"{lbl}: {val_min:.2f} min")
    ax.set_xlabel("Délai cart -> purchase (minutes, zoom <= 60 min)")
    ax.set_ylabel("Nombre de sessions")
    ax.set_title("Distribution fine des délais <= 60 minutes et percentiles")
    ax.legend()
    fig.tight_layout()
    chart3_path = out_dir / "cart_purchase_delay_zoom_60m.png"
    fig.savefig(chart3_path, dpi=150)
    plt.close(fig)

    return [chart1_path, chart2_path, chart3_path]
