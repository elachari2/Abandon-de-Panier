"""Live Kafka Producer -> Topic -> Consumer demonstration with synthetic demo events."""

from __future__ import annotations

import json
import sys
import uuid
from pathlib import Path

import pandas as pd
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from analytics.src.data_quality import (
    check_event_time_validity,
    check_event_types,
    check_price_validity,
)

BOOTSTRAP_SERVERS = "127.0.0.1:19092"
DEMO_TOPIC = "demo.ecommerce.events"


def ensure_demo_topic(admin: AdminClient, topic_name: str) -> None:
    """Create isolated 1-partition demo topic if not present (auto-create is false)."""
    md = admin.list_topics(timeout=5)
    if topic_name in md.topics and md.topics[topic_name].error is None:
        parts = len(md.topics[topic_name].partitions)
        print(f"Topic '{topic_name}' already exists (partitions={parts}).")
        return

    new_topic = NewTopic(
        topic=topic_name,
        num_partitions=1,
        replication_factor=1,
        config={"retention.ms": "86400000"},
    )
    futures = admin.create_topics([new_topic])
    futures[topic_name].result(timeout=10)
    print(f"Created isolated demo topic '{topic_name}' (partitions=1, rf=1, retention=24h).")


def validate_event_payload(payload: dict) -> list[str]:
    """Validate an incoming JSON event using reusable Sprint 1 data quality checks."""
    df = pd.DataFrame([payload])
    errors: list[str] = []
    required = {"event_time", "event_type", "product_id", "price", "user_id", "user_session"}
    missing_fields = [f for f in sorted(required) if f not in df.columns or pd.isna(df.loc[0, f])]
    if missing_fields:
        errors.append(f"missing_fields={missing_fields}")

    et = check_event_types(df)
    if et["unknown_counts"]:
        errors.append(f"unknown_event_type={list(et['unknown_counts'].keys())}")

    pr = check_price_validity(df)
    if pr["negative_count"] > 0 or pr["non_finite_count"] > 0:
        errors.append("invalid_price")

    tm = check_event_time_validity(df)
    if tm["invalid_format_count"] > 0:
        errors.append("invalid_event_time_format")

    return errors


def main() -> int:
    run_id = uuid.uuid4().hex[:8]
    print(f"=== Kafka Live Test (run_id={run_id}) ===")

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    md = admin.list_topics(timeout=5)
    print(f"Connected to Kafka broker(s): {[f'{b.id}:{b.host}:{b.port}' for b in md.brokers.values()]}")

    ensure_demo_topic(admin, DEMO_TOPIC)

    session_a = f"demo-sess-a-{run_id}"
    session_b = f"demo-sess-b-{run_id}"
    session_c = f"demo-sess-c-{run_id}"

    # Synthetic demonstration events clearly tagged with `demo-*` identifiers
    valid_events = [
        {
            "demo_run_id": run_id,
            "scenario": "A_view_cart_purchase",
            "event_time": "2019-10-15 10:00:00 UTC",
            "event_type": "view",
            "product_id": 9990001,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "demo-brand",
            "price": 199.99,
            "user_id": 999001,
            "user_session": session_a,
        },
        {
            "demo_run_id": run_id,
            "scenario": "A_view_cart_purchase",
            "event_time": "2019-10-15 10:02:00 UTC",
            "event_type": "cart",
            "product_id": 9990001,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "demo-brand",
            "price": 199.99,
            "user_id": 999001,
            "user_session": session_a,
        },
        {
            "demo_run_id": run_id,
            "scenario": "A_view_cart_purchase",
            "event_time": "2019-10-15 10:05:00 UTC",
            "event_type": "purchase",
            "product_id": 9990001,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "demo-brand",
            "price": 199.99,
            "user_id": 999001,
            "user_session": session_a,
        },
        {
            "demo_run_id": run_id,
            "scenario": "B_view_cart_abandon",
            "event_time": "2019-10-15 11:00:00 UTC",
            "event_type": "cart",
            "product_id": 9990002,
            "category_id": 2053013555631882655,
            "category_code": "electronics.smartphone",
            "brand": "demo-brand",
            "price": 349.50,
            "user_id": 999002,
            "user_session": session_b,
        },
    ]

    invalid_event = {
        "demo_run_id": run_id,
        "scenario": "INVALID_PAYLOAD_CHECK",
        "event_time": "bad-date",
        "event_type": "unknown_evt",
        "product_id": 9990003,
        "price": -42.0,
        "user_id": 999003,
        "user_session": session_c,
    }

    # Check pre-publish validation on invalid event
    invalid_errors = validate_event_payload(invalid_event)
    print(f"Pre-publish validation on intentionally invalid payload -> blocked with: {invalid_errors}")
    if not invalid_errors:
        print("ERROR: invalid event was not flagged!")
        return 1

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS, "acks": "all"})
    delivered: list[tuple[int, int, str]] = []

    def _on_delivery(err, msg) -> None:
        if err is not None:
            raise RuntimeError(f"Delivery failed: {err}")
        delivered.append((msg.partition(), msg.offset(), msg.key().decode("utf-8")))

    for ev in valid_events:
        producer.produce(
            topic=DEMO_TOPIC,
            key=ev["user_session"].encode("utf-8"),
            value=json.dumps(ev).encode("utf-8"),
            callback=_on_delivery,
        )
    producer.flush(timeout=10)
    print(f"Produced {len(delivered)} demo events: {delivered}")

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": f"demo-consumer-{run_id}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([DEMO_TOPIC])

    matched: list[tuple[str, dict]] = []
    attempts = 0
    try:
        while len(matched) < len(valid_events) and attempts < 20:
            attempts += 1
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                return 1
            key = msg.key().decode("utf-8") if msg.key() else ""
            val = json.loads(msg.value().decode("utf-8"))
            if val.get("demo_run_id") == run_id:
                errs = validate_event_payload(val)
                if errs:
                    print(f"ERROR: consumed valid demo event failed validation: {errs}")
                    return 1
                matched.append((key, val))
                print(
                    f"Consumed key={key} | partition={msg.partition()} offset={msg.offset()} "
                    f"| event_type={val['event_type']} | price={val['price']}"
                )
    finally:
        consumer.close()

    if len(matched) != len(valid_events):
        print(f"ERROR: expected {len(valid_events)} events for run_id={run_id}, got {len(matched)}")
        return 1

    print(f"[PASS] Kafka PRODUCER -> '{DEMO_TOPIC}' -> CONSUMER verified ({len(matched)}/{len(valid_events)} messages).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
