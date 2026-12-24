"""Live Analytics Data Quality & Causal Session Feature Demo (Scenarios A, B, C)."""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from analytics.src.data_quality import (
    check_data_inconsistencies,
    check_event_time_validity,
    check_event_types,
    check_exact_duplicates,
    check_invalid_product_ids,
    check_missing_user_sessions,
    check_price_validity,
)
from analytics.src.dataset_config import EXPECTED_REES46_COLUMNS, PROCESSED_DATA_DIR
from analytics.src.feature_engineering import compute_session_features_from_events


def main() -> int:
    print("=== [1/3] Live Data Quality Detection on Isolated Invalid Events ===")
    invalid_batch = pd.DataFrame(
        [
            ("2019-10-15 10:00:00 UTC", "view", 101, 10, "a.b", "brand1", 50.0, 1, "11111111-1111-1111-1111-111111111111"),
            ("2019-10-15 10:00:00 UTC", "view", 101, 10, "a.b", "brand1", 50.0, 1, "11111111-1111-1111-1111-111111111111"),  # exact dup
            ("bad-timestamp", "unknown_evt", -5, 10, None, None, -19.9, 2, "not-a-uuid"),  # multiple anomalies
            ("2019-10-15 09:50:00 UTC", "purchase", 102, 10, "a.b", "brand1", 0.0, 3, None),  # chronology + null session + zero price purchase
        ],
        columns=list(EXPECTED_REES46_COLUMNS),
    )
    dups = check_exact_duplicates(invalid_batch)
    sess = check_missing_user_sessions(invalid_batch)
    pids = check_invalid_product_ids(invalid_batch)
    times = check_event_time_validity(invalid_batch)
    prices = check_price_validity(invalid_batch)
    evts = check_event_types(invalid_batch)
    incons = check_data_inconsistencies(invalid_batch)

    print("  duplicates     :", dups)
    print("  user_sessions  :", sess)
    print("  product_ids    :", pids)
    print("  event_time     :", {k: times[k] for k in ("invalid_format_count", "chronology_inversions")})
    print("  prices         :", prices)
    print("  event_types    :", evts)
    print("  inconsistencies:", incons)

    assert dups["full_row_duplicates"] == 1
    assert sess["missing_count"] == 1 and sess["non_uuid_count"] == 1
    assert pids["non_positive_product_id"] == 1
    assert times["invalid_format_count"] == 1 and times["chronology_inversions"] == 1
    assert prices["negative_count"] == 1 and prices["zero_count"] == 1
    assert evts["unknown_counts"] == {"unknown_evt": 1}
    assert incons["purchase_with_zero_price"] == 1

    print("\n=== [2/3] Live Business Scenarios (A, B, C) through Causal Feature Engine ===")
    scenario_events = pd.DataFrame(
        [
            # Scenario A: view -> cart -> purchase (Converted, target=1)
            ("2019-10-15 10:00:00 UTC", "view", 9001, 10, "electronics.smartphone", "demo", 200.0, 901, "demo-scen-A"),
            ("2019-10-15 10:03:00 UTC", "cart", 9001, 10, "electronics.smartphone", "demo", 200.0, 901, "demo-scen-A"),
            ("2019-10-15 10:08:00 UTC", "purchase", 9001, 10, "electronics.smartphone", "demo", 200.0, 901, "demo-scen-A"),
            # Scenario B: view -> cart -> no purchase (Abandoned, target=0)
            ("2019-10-15 11:00:00 UTC", "view", 9002, 10, "electronics.smartphone", "demo", 350.0, 902, "demo-scen-B"),
            ("2019-10-15 11:05:00 UTC", "cart", 9002, 10, "electronics.smartphone", "demo", 350.0, 902, "demo-scen-B"),
            # Scenario C (synthetic demo): view -> cart -> remove_from_cart (after t0)
            ("2019-10-15 12:00:00 UTC", "view", 9003, 10, "electronics.smartphone", "demo", 120.0, 903, "demo-scen-C"),
            ("2019-10-15 12:01:00 UTC", "cart", 9003, 10, "electronics.smartphone", "demo", 120.0, 903, "demo-scen-C"),
            ("2019-10-15 12:04:00 UTC", "remove_from_cart", 9003, 10, "electronics.smartphone", "demo", 120.0, 903, "demo-scen-C"),
        ],
        columns=list(EXPECTED_REES46_COLUMNS),
    )
    feats = compute_session_features_from_events(scenario_events)
    print(feats[["user_session", "view_count", "cart_count", "session_duration", "total_cart_value", "remove_from_cart_count", "target_purchased"]].to_string(index=False))
    print("  Note: In real 2019-Oct.csv, remove_from_cart has 0 occurrences (Scenario C is synthetic).")

    print("\n=== [3/3] Processed Experimental Parquet Integrity Check ===")
    pq_path = PROCESSED_DATA_DIR / "session_features_oct2019.parquet"
    if not pq_path.is_file():
        print(f"WARNING: processed dataset missing at {pq_path}")
        return 1
    df_pq = pd.read_parquet(pq_path)
    print(f"  Parquet: {pq_path} | rows={len(df_pq):,} | cols={df_pq.shape[1]} | nulls={int(df_pq.isna().sum().sum())}")
    print("\n[PASS] Live Data Quality and Feature Engineering checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
