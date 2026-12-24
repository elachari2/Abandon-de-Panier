"""Robust chunked Kafka producer for REES46 e-commerce events (Ticket B1)."""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from dotenv import load_dotenv

from analytics.src.chunk_reader import ChunkReaderConfig, iter_rees46_chunks, resolve_rees46_csv_path

ALLOWED_EVENT_TYPES: frozenset[str] = frozenset({"view", "cart", "purchase"})
SCHEMA_VERSION = "1.0"


@dataclass(frozen=True)
class ProducerSettings:
    """Externalized configuration loaded from environment variables."""

    bootstrap_servers: str
    raw_topic: str
    dlq_topic: str
    chunk_size: int
    acks: str = "all"
    retries: int = 5
    linger_ms: int = 20
    batch_size: int = 65536

    @classmethod
    def from_env(cls) -> ProducerSettings:
        load_dotenv()
        port = os.getenv("KAFKA_EXTERNAL_PORT", "19092")
        default_bs = f"localhost:{port}"
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", default_bs),
            raw_topic=os.getenv("KAFKA_RAW_TOPIC", "ecommerce.raw.events"),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "ecommerce.dlq.events"),
            chunk_size=int(os.getenv("REES46_PRODUCER_CHUNK_SIZE", "50000")),
        )


def configure_logger() -> logging.Logger:
    """Configure structured JSON-like logging."""
    logger = logging.getLogger("rees46_producer")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            '{"timestamp":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","message":%(message)s}'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger


def _clean_optional_str(value: Any) -> str | None:
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    return text if text else None


def validate_and_serialize_event(
    row: dict[str, Any],
    source_file: str = "2019-Oct.csv",
) -> tuple[bool, str | None, str, str | None]:
    """Validate a raw REES46 row and return (is_valid, partition_key, json_payload, error_reason).

    Never invents or simulates `remove_from_cart` or missing fields.
    """
    errors: list[str] = []

    event_time_raw = _clean_optional_str(row.get("event_time"))
    if event_time_raw is None:
        errors.append("missing_event_time")

    event_type = _clean_optional_str(row.get("event_type"))
    if event_type is None or event_type not in ALLOWED_EVENT_TYPES:
        errors.append(f"invalid_event_type:{event_type}")

    product_id_raw = row.get("product_id")
    product_id: int | None = None
    if product_id_raw is None or pd.isna(product_id_raw):
        errors.append("missing_product_id")
    else:
        try:
            product_id = int(product_id_raw)
            if product_id <= 0:
                errors.append("non_positive_product_id")
        except (TypeError, ValueError):
            errors.append("invalid_product_id")

    user_id_raw = row.get("user_id")
    user_id: int | None = None
    if user_id_raw is None or pd.isna(user_id_raw):
        errors.append("missing_user_id")
    else:
        try:
            user_id = int(user_id_raw)
            if user_id <= 0:
                errors.append("non_positive_user_id")
        except (TypeError, ValueError):
            errors.append("invalid_user_id")

    price_raw = row.get("price")
    price: float | None = None
    if price_raw is None or pd.isna(price_raw):
        errors.append("missing_price")
    else:
        try:
            price = float(price_raw)
            if not math.isfinite(price) or price < 0.0:
                errors.append("invalid_price")
        except (TypeError, ValueError):
            errors.append("invalid_price")

    user_session = _clean_optional_str(row.get("user_session"))
    if user_session is None:
        errors.append("missing_user_session")

    category_id_raw = row.get("category_id")
    category_id = int(category_id_raw) if category_id_raw is not None and not pd.isna(category_id_raw) else None

    ingested_at = datetime.now(timezone.utc).isoformat()

    if errors:
        dlq_payload = json.dumps(
            {
                "schema_version": SCHEMA_VERSION,
                "ingested_at": ingested_at,
                "source_file": source_file,
                "error_reasons": errors,
                "raw_event": {
                    "event_time": event_time_raw,
                    "event_type": event_type,
                    "product_id": str(product_id_raw) if product_id_raw is not None and not pd.isna(product_id_raw) else None,
                    "category_id": str(category_id) if category_id is not None else None,
                    "category_code": _clean_optional_str(row.get("category_code")),
                    "brand": _clean_optional_str(row.get("brand")),
                    "price": str(price_raw) if price_raw is not None and not pd.isna(price_raw) else None,
                    "user_id": str(user_id_raw) if user_id_raw is not None and not pd.isna(user_id_raw) else None,
                    "user_session": user_session,
                },
            },
            ensure_ascii=False,
        )
        fallback_key = user_session or (str(user_id) if user_id is not None else None)
        return False, fallback_key, dlq_payload, ",".join(errors)

    payload = json.dumps(
        {
            "schema_version": SCHEMA_VERSION,
            "ingested_at": ingested_at,
            "source_file": source_file,
            "event_time": event_time_raw,
            "event_type": event_type,
            "product_id": product_id,
            "category_id": category_id,
            "category_code": _clean_optional_str(row.get("category_code")),
            "brand": _clean_optional_str(row.get("brand")),
            "price": round(float(price), 2),
            "user_id": user_id,
            "user_session": user_session,
        },
        ensure_ascii=False,
    )
    return True, user_session, payload, None


class REES46KafkaProducer:
    """Chunked Kafka producer with delivery tracking, DLQ routing, and graceful shutdown."""

    def __init__(self, settings: ProducerSettings, dry_run: bool = False) -> None:
        self.settings = settings
        self.dry_run = dry_run
        self.logger = configure_logger()
        self._stop_requested = False

        self.read_count = 0
        self.published_count = 0
        self.dlq_count = 0
        self.failed_count = 0

        self.backend = "dry_run"
        self.producer: Any = None
        self._kafka_python_backend = False

        if not dry_run:
            try:
                from confluent_kafka import Producer

                self.producer = Producer(
                    {
                        "bootstrap.servers": settings.bootstrap_servers,
                        "acks": settings.acks,
                        "retries": settings.retries,
                        "enable.idempotence": True,
                        "linger.ms": settings.linger_ms,
                        "batch.size": settings.batch_size,
                        "client.id": "rees46-chunked-producer",
                    }
                )
                self.backend = "confluent_kafka"
            except ImportError:
                from kafka import KafkaProducer

                self.producer = KafkaProducer(
                    bootstrap_servers=settings.bootstrap_servers,
                    acks=settings.acks,
                    retries=settings.retries,
                    linger_ms=settings.linger_ms,
                    batch_size=settings.batch_size,
                    client_id="rees46-chunked-producer",
                )
                self.backend = "kafka-python-ng"
                self._kafka_python_backend = True

    def request_stop(self, *_args: Any) -> None:
        self._stop_requested = True

    def _on_delivery(self, err: Any, _msg: Any, is_dlq: bool = False) -> None:
        if err is not None:
            self.failed_count += 1
        elif is_dlq:
            self.dlq_count += 1
        else:
            self.published_count += 1

    def _produce_with_backpressure(self, topic: str, key: str | None, value: str, is_dlq: bool) -> None:
        if self.dry_run:
            if is_dlq:
                self.dlq_count += 1
            else:
                self.published_count += 1
            return

        assert self.producer is not None
        encoded_key = key.encode("utf-8") if key is not None else None
        encoded_val = value.encode("utf-8")

        if self._kafka_python_backend:
            future = self.producer.send(topic, key=encoded_key, value=encoded_val)
            future.add_callback(lambda _meta, dlq=is_dlq: self._on_delivery(None, None, is_dlq=dlq))
            future.add_errback(lambda exc, dlq=is_dlq: self._on_delivery(exc, None, is_dlq=dlq))
            return

        while True:
            try:
                self.producer.produce(
                    topic=topic,
                    key=encoded_key,
                    value=encoded_val,
                    on_delivery=lambda err, msg, dlq=is_dlq: self._on_delivery(err, msg, is_dlq=dlq),
                )
                break
            except BufferError:
                self.producer.poll(0.1)

        self.producer.poll(0)

    def run(
        self,
        csv_path: Path | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Stream CSV chunks and publish events up to `limit` (or full file if None)."""
        resolved_csv = csv_path if csv_path is not None else resolve_rees46_csv_path()
        source_name = resolved_csv.name
        cfg = ChunkReaderConfig(chunksize=self.settings.chunk_size, parse_event_time=False)

        t_start = time.time()
        self.logger.info(
            json.dumps(
                {
                    "event": "producer_started",
                    "csv_path": str(resolved_csv),
                    "bootstrap_servers": self.settings.bootstrap_servers,
                    "raw_topic": self.settings.raw_topic,
                    "dlq_topic": self.settings.dlq_topic,
                    "limit": limit,
                    "dry_run": self.dry_run,
                }
            )
        )

        try:
            for chunk in iter_rees46_chunks(csv_path=resolved_csv, config=cfg):
                if self._stop_requested:
                    break
                for row in chunk.to_dict(orient="records"):
                    if self._stop_requested or (limit is not None and self.read_count >= limit):
                        break
                    self.read_count += 1
                    is_valid, key, payload, _err = validate_and_serialize_event(row, source_file=source_name)
                    target_topic = self.settings.raw_topic if is_valid else self.settings.dlq_topic
                    self._produce_with_backpressure(target_topic, key, payload, is_dlq=(not is_valid))

                if limit is not None and self.read_count >= limit:
                    break
        finally:
            if self.producer is not None:
                if self._kafka_python_backend:
                    self.producer.flush(timeout=30.0)
                    self.producer.close(timeout=10.0)
                else:
                    remaining = self.producer.flush(timeout=30.0)
                    if remaining > 0:
                        self.failed_count += remaining

        duration_sec = round(time.time() - t_start, 3)
        metrics = {
            "read_count": self.read_count,
            "published_count": self.published_count,
            "dlq_count": self.dlq_count,
            "failed_count": self.failed_count,
            "duration_sec": duration_sec,
            "stopped_early": self._stop_requested,
        }
        self.logger.info(json.dumps({"event": "producer_finished", **metrics}))
        return metrics


def main() -> int:
    parser = argparse.ArgumentParser(description="REES46 Chunked Kafka Producer (B1)")
    parser.add_argument("--csv-path", type=Path, default=None, help="Path to REES46 CSV file")
    parser.add_argument("--limit", type=int, default=100, help="Max events to publish (0 = unlimited)")
    parser.add_argument("--dry-run", action="store_true", help="Validate without sending to Kafka")
    args = parser.parse_args()

    settings = ProducerSettings.from_env()
    runner = REES46KafkaProducer(settings=settings, dry_run=args.dry_run)
    signal.signal(signal.SIGINT, runner.request_stop)
    signal.signal(signal.SIGTERM, runner.request_stop)

    effective_limit = None if args.limit <= 0 else args.limit
    metrics = runner.run(csv_path=args.csv_path, limit=effective_limit)
    return 0 if metrics["failed_count"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
