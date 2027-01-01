"""Real integration tests for PostgreSQL -> Debezium -> Kafka CDC (Ticket B2).

Uses the existing Sprint 1 infrastructure (no Docker reset, no topic deletion).
Runs INSERT, UPDATE, DELETE on a unique synthetic product_id and always cleans up.
Also verifies connector restart recovery without unexpected duplicate events.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import unittest
import urllib.error
import urllib.request
import uuid

from confluent_kafka import Consumer

from infrastructure.debezium.cdc_validator import parse_cdc_message

CONNECT_URL = os.getenv("CONNECT_REST_URL", "http://127.0.0.1:18083")
CONNECTOR_NAME = "postgres-products-cdc"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
CDC_TOPIC = "cdc.public.products"
DOCKER_EXE = os.getenv(
    "DOCKER_EXE",
    r"C:\Users\LAPTOP\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe",
)


def _http_json(method: str, url: str, body: bytes | None = None) -> tuple[int, dict | list | None]:
    headers = {"Content-Type": "application/json"} if method in {"POST", "PUT"} else {}
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8").strip()
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as exc:
        return exc.code, None


def _psql(sql: str) -> str:
    docker_bin = DOCKER_EXE if os.path.isfile(DOCKER_EXE) else "docker"
    cmd = [
        docker_bin,
        "compose",
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        "ecommerce",
        "-d",
        "ecommerce",
        "-v",
        "ON_ERROR_STOP=1",
        "-t",
        "-A",
        "-c",
        sql,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, check=True, timeout=15)
    return res.stdout.strip()


def _read_cdc_for_product(product_id: int, expected_count: int = 4, timeout_sec: float = 15.0) -> list:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": f"b2-it-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    found = []
    deadline = time.time() + timeout_sec
    try:
        consumer.subscribe([CDC_TOPIC])
        while len(found) < expected_count and time.time() < deadline:
            msg = consumer.poll(timeout=1.0)
            if msg is None or msg.error():
                continue
            parsed = parse_cdc_message(msg.key(), msg.value())
            if parsed.product_id == product_id:
                found.append(parsed)
    finally:
        consumer.close()
    return found


def _topic_end_offset() -> int:
    docker_bin = DOCKER_EXE if os.path.isfile(DOCKER_EXE) else "docker"
    res = subprocess.run(
        [
            docker_bin,
            "compose",
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            "kafka:9092",
            "--topic",
            CDC_TOPIC,
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=15,
    )
    # Format: cdc.public.products:0:4
    return int(res.stdout.strip().split(":")[-1])


class TestB2CdcKafkaIntegration(unittest.TestCase):
    """Live verification against PostgreSQL 16.6 + Debezium 3.0.0 + Kafka 3.9.1."""

    def test_01_connect_available_and_connector_running(self) -> None:
        code, info = _http_json("GET", f"{CONNECT_URL}/")
        self.assertEqual(code, 200)
        self.assertIsInstance(info, dict)

        code, status = _http_json("GET", f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status")
        self.assertEqual(code, 200)
        assert isinstance(status, dict)
        self.assertEqual(status["connector"]["state"], "RUNNING")
        self.assertEqual(status["tasks"][0]["state"], "RUNNING")

    def test_02_non_existent_connector_returns_404(self) -> None:
        code, _ = _http_json("GET", f"{CONNECT_URL}/connectors/non-existent-cdc/status")
        self.assertEqual(code, 404)

    def test_03_insert_update_delete_and_tombstone_captured(self) -> None:
        test_id = 999100000 + int(uuid.uuid4().int % 900000)
        try:
            _psql(
                f"INSERT INTO products (product_id, category_id, category_code, brand, price, currency) "
                f"VALUES ({test_id}, 2053013555631882655, 'electronics.smartphone', 'b2-it-brand', 150.00, 'EUR');"
            )
            time.sleep(1.5)
            _psql(
                f"UPDATE products SET price = 175.50, brand = 'b2-it-updated' WHERE product_id = {test_id};"
            )
            time.sleep(1.5)
            _psql(f"DELETE FROM products WHERE product_id = {test_id};")
        finally:
            _psql(f"DELETE FROM products WHERE product_id = {test_id};")

        remaining = int(_psql(f"SELECT count(*) FROM products WHERE product_id = {test_id};"))
        self.assertEqual(remaining, 0)

        events = _read_cdc_for_product(test_id, expected_count=4, timeout_sec=15.0)
        self.assertEqual(len(events), 4, f"Expected 4 CDC events (c,u,d,tombstone), got {len(events)}")

        c_ev, u_ev, d_ev, tomb_ev = events
        self.assertEqual(c_ev.op, "c")
        self.assertIsNone(c_ev.before)
        self.assertEqual(c_ev.after["price"], 150.0)
        self.assertEqual(c_ev.source_table, "products")
        self.assertEqual(c_ev.source_schema, "public")
        self.assertIsNotNone(c_ev.ts_ms)
        self.assertTrue(c_ev.has_schema_envelope)

        self.assertEqual(u_ev.op, "u")
        self.assertEqual(u_ev.after["price"], 175.5)
        self.assertEqual(u_ev.after["brand"], "b2-it-updated")

        self.assertEqual(d_ev.op, "d")
        self.assertIsNone(d_ev.after)
        self.assertEqual(d_ev.before["product_id"], test_id)

        self.assertTrue(tomb_ev.is_tombstone)
        self.assertEqual(tomb_ev.product_id, test_id)

    def test_04_connector_restart_preserves_state_without_duplicates(self) -> None:
        offset_before = _topic_end_offset()
        code, _ = _http_json(
            "POST",
            f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/restart?includeTasks=true",
            body=b"",
        )
        self.assertIn(code, {200, 202, 204})

        # Wait until connector and task return to RUNNING
        deadline = time.time() + 25.0
        state_ok = False
        while time.time() < deadline:
            code, status = _http_json("GET", f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}/status")
            if (
                code == 200
                and isinstance(status, dict)
                and status["connector"]["state"] == "RUNNING"
                and status["tasks"][0]["state"] == "RUNNING"
            ):
                state_ok = True
                break
            time.sleep(1.0)
        self.assertTrue(state_ok, "Connector did not return to RUNNING after restart")

        time.sleep(2.0)
        offset_after = _topic_end_offset()
        self.assertEqual(
            offset_before,
            offset_after,
            f"Unexpected duplicate events after restart: before={offset_before}, after={offset_after}",
        )


if __name__ == "__main__":
    unittest.main()
