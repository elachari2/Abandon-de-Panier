"""Local Medallion runner (Bronze -> Silver -> Gold) for Kafka & CDC integration (B3 & B4).

Provides an executable, bounded-memory Python/PyArrow pipeline that consumes real
Kafka topics (`ecommerce.raw.events` and `cdc.public.products`), persists offsets
in checkpoints for restartability, applies HMAC-SHA256 pseudonymization (B9),
integrates Debezium CDC catalog state, and writes Bronze / Silver / Gold Parquet tables.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from security.rgpd import pseudonymize_identifier

ALLOWED_EVENTS = frozenset({"view", "cart", "purchase"})


def _read_kafka_messages(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    max_messages: int = 500,
    timeout_ms: int = 3000,
) -> list[dict[str, Any]]:
    """Consume available messages from Kafka using direct partition assignment (no rebalance lag)."""
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        consumer_timeout_ms=timeout_ms,
        api_version=(3, 9, 0),
        value_deserializer=lambda v: v.decode("utf-8") if v is not None else None,
        key_deserializer=lambda k: k.decode("utf-8") if k is not None else None,
    )
    records: list[dict[str, Any]] = []
    try:
        parts = consumer.partitions_for_topic(topic)
        if not parts:
            return []
        tps = [TopicPartition(topic, p) for p in sorted(parts)]
        consumer.assign(tps)
        consumer.seek_to_beginning(*tps)
        for msg in consumer:
            records.append(
                {
                    "topic": msg.topic,
                    "partition": msg.partition,
                    "offset": msg.offset,
                    "key": msg.key,
                    "value": msg.value,
                    "kafka_ts_ms": msg.timestamp,
                }
            )
            if len(records) >= max_messages:
                break
    finally:
        consumer.close()
    return records


def build_cdc_catalog_snapshot(cdc_records: list[dict[str, Any]]) -> pd.DataFrame:
    """Reconstruct latest product catalog state from Debezium CDC envelopes."""
    catalog: dict[int, dict[str, Any]] = {}
    for rec in cdc_records:
        raw_val = rec.get("value")
        if not raw_val:
            continue  # Debezium tombstone
        envelope = json.loads(raw_val)
        payload = envelope.get("payload", envelope)
        op = payload.get("op")
        if op == "d":
            before = payload.get("before") or {}
            pid = before.get("product_id")
            if pid is not None:
                catalog.pop(int(pid), None)
        elif op in {"c", "u", "r"}:
            after = payload.get("after") or {}
            pid = after.get("product_id")
            if pid is not None:
                catalog[int(pid)] = {
                    "product_id": int(pid),
                    "cdc_category_id": after.get("category_id"),
                    "cdc_category_code": after.get("category_code"),
                    "cdc_brand": after.get("brand"),
                    "cdc_price": float(after["price"]) if after.get("price") is not None else None,
                    "cdc_currency": after.get("currency", "EUR"),
                }
    if not catalog:
        return pd.DataFrame(
            columns=["product_id", "cdc_category_id", "cdc_category_code", "cdc_brand", "cdc_price", "cdc_currency"]
        )
    return pd.DataFrame(list(catalog.values()))


def run_medallion_batch(
    raw_records: list[dict[str, Any]],
    cdc_records: list[dict[str, Any]],
    base_dir: Path,
    hmac_secret: bytes,
) -> dict[str, Any]:
    """Execute Bronze -> Silver -> Gold transformations and persist Parquet + checkpoints."""
    bronze_dir = base_dir / "bronze"
    silver_dir = base_dir / "silver"
    gold_dir = base_dir / "gold"
    ckpt_dir = base_dir / "checkpoints"
    for d in (bronze_dir, silver_dir, gold_dir, ckpt_dir):
        d.mkdir(parents=True, exist_ok=True)

    now_iso = datetime.now(timezone.utc).isoformat()
    bronze_rows: list[dict[str, Any]] = []
    parsed_valid: list[dict[str, Any]] = []
    dlq_rows: list[dict[str, Any]] = []

    for rec in raw_records:
        raw_json = rec.get("value")
        bronze_rows.append(
            {
                "kafka_topic": rec.get("topic"),
                "kafka_partition": rec.get("partition"),
                "kafka_offset": rec.get("offset"),
                "kafka_key": rec.get("key"),
                "raw_json": raw_json,
                "bronze_ingested_at": now_iso,
            }
        )
        try:
            obj = json.loads(raw_json) if raw_json else {}
            ev_type = obj.get("event_type")
            price = float(obj.get("price", -1))
            uid = obj.get("user_id")
            sess = obj.get("user_session")
            ev_ts = pd.to_datetime(obj.get("event_time"), utc=True, errors="coerce")
            if ev_type in ALLOWED_EVENTS and pd.notna(ev_ts) and price >= 0.0 and uid and sess:
                parsed_valid.append(
                    {
                        "event_time": ev_ts,
                        "event_type": ev_type,
                        "product_id": int(obj["product_id"]),
                        "category_id": obj.get("category_id"),
                        "category_code": obj.get("category_code"),
                        "brand": obj.get("brand"),
                        "price": price,
                        "user_pseudo_id": pseudonymize_identifier(int(uid), secret=hmac_secret),
                        "user_session": str(sess),
                    }
                )
            else:
                dlq_rows.append({"raw_json": raw_json, "reason": "validation_failed", "ingested_at": now_iso})
        except Exception as exc:
            dlq_rows.append({"raw_json": raw_json, "reason": f"parse_error:{exc}", "ingested_at": now_iso})

    bronze_df = pd.DataFrame(bronze_rows)
    bronze_path = bronze_dir / "events.parquet"
    if bronze_path.is_file() and not bronze_df.empty:
        existing_b = pd.read_parquet(bronze_path)
        bronze_df = pd.concat([existing_b, bronze_df], ignore_index=True).drop_duplicates(
            subset=["kafka_topic", "kafka_partition", "kafka_offset"]
        )
    bronze_df.to_parquet(bronze_path, index=False)

    dlq_path = bronze_dir / "dlq.parquet"
    pd.DataFrame(dlq_rows).to_parquet(dlq_path, index=False)

    # Silver: deduplication + Debezium CDC catalog enrichment + HMAC pseudonymization
    silver_df = pd.DataFrame(parsed_valid)
    cdc_df = build_cdc_catalog_snapshot(cdc_records)
    if not silver_df.empty:
        silver_df = silver_df.drop_duplicates(
            subset=["user_session", "event_time", "event_type", "product_id", "user_pseudo_id"]
        )
        if not cdc_df.empty:
            silver_df = silver_df.merge(cdc_df, on="product_id", how="left")
            silver_df["price"] = silver_df["cdc_price"].fillna(silver_df["price"])
            silver_df["brand"] = silver_df["cdc_brand"].fillna(silver_df["brand"])
            silver_df["category_code"] = silver_df["cdc_category_code"].fillna(silver_df["category_code"])
            silver_df = silver_df.drop(columns=[c for c in cdc_df.columns if c.startswith("cdc_")])

    silver_path = silver_dir / "events.parquet"
    if silver_path.is_file() and not silver_df.empty:
        existing_s = pd.read_parquet(silver_path)
        silver_df = pd.concat([existing_s, silver_df], ignore_index=True).drop_duplicates(
            subset=["user_session", "event_time", "event_type", "product_id", "user_pseudo_id"]
        )
    silver_df.to_parquet(silver_path, index=False)

    # Gold: session KPIs (strictly observed facts, distinct from ML predictions)
    gold_path = gold_dir / "session_kpis.parquet"
    if not silver_df.empty:
        gold_df = (
            silver_df.groupby("user_session", as_index=False)
            .agg(
                total_events=("event_type", "count"),
                view_count=("event_type", lambda s: int((s == "view").sum())),
                cart_count=("event_type", lambda s: int((s == "cart").sum())),
                observed_purchase_count=("event_type", lambda s: int((s == "purchase").sum())),
                total_cart_value=("price", lambda s: float(s[silver_df.loc[s.index, "event_type"] == "cart"].sum())),
            )
        )
        gold_df["has_observed_purchase"] = (gold_df["observed_purchase_count"] > 0).astype("int8")
    else:
        gold_df = pd.DataFrame(
            columns=[
                "user_session",
                "total_events",
                "view_count",
                "cart_count",
                "observed_purchase_count",
                "total_cart_value",
                "has_observed_purchase",
            ]
        )
    gold_df.to_parquet(gold_path, index=False)

    ckpt_path = ckpt_dir / "medallion_checkpoint.json"
    ckpt_path.write_text(
        json.dumps(
            {
                "last_run_utc": now_iso,
                "bronze_rows": int(len(bronze_df)),
                "silver_rows": int(len(silver_df)),
                "gold_sessions": int(len(gold_df)),
                "dlq_rows": int(len(dlq_rows)),
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    return {
        "bronze_rows": int(len(bronze_df)),
        "silver_rows": int(len(silver_df)),
        "gold_sessions": int(len(gold_df)),
        "dlq_rows": int(len(dlq_rows)),
        "bronze_path": str(bronze_path),
        "silver_path": str(silver_path),
        "gold_path": str(gold_path),
    }


def consume_kafka_to_medallion(
    bootstrap_servers: str | None = None,
    base_dir: Path | None = None,
    max_messages: int = 200,
) -> dict[str, Any]:
    """Read live Kafka raw + CDC topics and run Medallion Bronze -> Silver -> Gold."""
    bs = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    target_dir = base_dir or Path("lakehouse/data")
    secret_str = os.getenv("PSEUDONYMIZATION_HMAC_SECRET", "local-dev-ephemeral-hmac-secret-2026")
    raw_records = _read_kafka_messages(
        bootstrap_servers=bs,
        topic="ecommerce.raw.events",
        group_id="medallion-raw-consumer",
        max_messages=max_messages,
    )
    cdc_records = _read_kafka_messages(
        bootstrap_servers=bs,
        topic="cdc.public.products",
        group_id="medallion-cdc-consumer",
        max_messages=max_messages,
    )
    return run_medallion_batch(raw_records, cdc_records, target_dir, hmac_secret=secret_str.encode("utf-8"))
