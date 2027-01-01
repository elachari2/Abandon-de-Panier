"""Chunked REES46 -> Kafka producer runner with rejection isolation and metrics (B1)."""

from __future__ import annotations

import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from analytics.src.chunk_reader import (
    ChunkReaderConfig,
    iter_rees46_chunks,
    resolve_rees46_csv_path,
)
from streaming.producer.config import ProducerConfig
from streaming.producer.kafka_client import KafkaConnectionError, KafkaProducerClient
from streaming.producer.metrics import ProducerMetrics
from streaming.producer.serializer import serialize_rees46_row

VALID_MODES = frozenset({"test", "sample", "full"})


def configure_logger(level: str = "INFO") -> logging.Logger:
    """Configure a structured logger for the producer."""
    logger = logging.getLogger("streaming.producer")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter(
                '{"timestamp":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","message":"%(message)s"}'
            )
        )
        logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger


class REES46StreamProducer:
    """Reads REES46 CSV in bounded-memory chunks and publishes raw JSON events to Kafka."""

    def __init__(
        self,
        config: ProducerConfig,
        kafka_client: KafkaProducerClient | None = None,
        dry_run: bool = False,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.dry_run = dry_run
        self.logger = logger or configure_logger(config.log_level)
        self.kafka_client = kafka_client or (
            None if dry_run else KafkaProducerClient(config=config, logger=self.logger)
        )
        self._stop_requested = False

    def request_stop(self, *_args: Any) -> None:
        """Signal graceful shutdown on SIGINT/SIGTERM."""
        self.logger.warning("Stop signal received; finishing current batch and flushing Kafka...")
        self._stop_requested = True

    def _write_reject(self, handle: Any, source_file: str, row_num: int, errors: tuple[str, ...], raw_row: dict[str, Any]) -> None:
        record = {
            "rejected_at_utc": datetime.now(timezone.utc).isoformat(),
            "source_file": source_file,
            "row_number": row_num,
            "errors": list(errors),
            "raw_row": raw_row,
        }
        handle.write(json.dumps(record, ensure_ascii=False) + "\n")

    def run(
        self,
        csv_path: Path | None = None,
        mode: str = "test",
        limit: int | None = 100,
        max_chunks: int | None = None,
    ) -> ProducerMetrics:
        """Execute ingestion in `test`, `sample`, or `full` mode.

        Modes:
        - `test`: bounded by `limit` events (defaults to 100 if None).
        - `sample`: bounded by `max_chunks` chunks (defaults to 1 if None).
        - `full`: reads the entire CSV progressively without loading it in memory.
        """
        if mode not in VALID_MODES:
            raise ValueError(f"Unsupported mode '{mode}'. Expected one of {sorted(VALID_MODES)}.")

        effective_limit: int | None
        effective_max_chunks: int | None
        if mode == "test":
            effective_limit = 100 if limit is None else limit
            effective_max_chunks = max_chunks
            if effective_limit <= 0:
                raise ValueError(f"limit must be > 0 in test mode, got {effective_limit}")
        elif mode == "sample":
            effective_limit = limit
            effective_max_chunks = 1 if max_chunks is None else max_chunks
            if effective_max_chunks <= 0:
                raise ValueError(
                    f"max_chunks must be > 0 in sample mode, got {effective_max_chunks}"
                )
        else:
            effective_limit = None
            effective_max_chunks = None

        resolved_csv = csv_path if csv_path is not None else resolve_rees46_csv_path()
        chunk_cfg = ChunkReaderConfig(chunksize=self.config.chunk_size, parse_event_time=False)

        metrics = ProducerMetrics(
            topic=self.config.topic,
            chunk_size=self.config.chunk_size,
            mode=mode,
            dry_run=self.dry_run,
        )

        # Verify Kafka connectivity BEFORE streaming the CSV
        if not self.dry_run:
            assert self.kafka_client is not None
            self.kafka_client.connect()

        self.config.reject_file.parent.mkdir(parents=True, exist_ok=True)

        def _on_delivery(success: bool, err_msg: str | None) -> None:
            if success:
                metrics.published_messages += 1
            else:
                metrics.kafka_errors += 1
                self.logger.error("Delivery failure recorded: %s", err_msg)

        t_start = time.perf_counter()
        self.logger.info(
            "Starting producer mode=%s csv=%s topic=%s chunk_size=%d limit=%s max_chunks=%s dry_run=%s",
            mode,
            resolved_csv,
            self.config.topic,
            self.config.chunk_size,
            effective_limit,
            effective_max_chunks,
            self.dry_run,
        )

        try:
            with self.config.reject_file.open("a", encoding="utf-8") as reject_fh:
                for chunk in iter_rees46_chunks(
                    csv_path=resolved_csv,
                    config=chunk_cfg,
                    max_chunks=effective_max_chunks,
                ):
                    if self._stop_requested:
                        break
                    metrics.chunks_processed += 1

                    for row in chunk.to_dict(orient="records"):
                        if self._stop_requested:
                            break
                        if effective_limit is not None and metrics.rows_read >= effective_limit:
                            break

                        metrics.rows_read += 1
                        event = serialize_rees46_row(row)

                        if not event.is_valid or event.payload is None:
                            metrics.rejected_messages += 1
                            self._write_reject(
                                reject_fh,
                                resolved_csv.name,
                                metrics.rows_read,
                                event.errors,
                                event.raw_row,
                            )
                            self.logger.warning(
                                "Rejected row #%d errors=%s",
                                metrics.rows_read,
                                ",".join(event.errors),
                            )
                            continue

                        metrics.valid_messages += 1
                        if event.key is None:
                            metrics.missing_session_keys += 1

                        if self.dry_run:
                            metrics.published_messages += 1
                        else:
                            assert self.kafka_client is not None
                            self.kafka_client.publish(
                                key=event.key,
                                payload=event.payload,
                                on_result=_on_delivery,
                            )

                    if effective_limit is not None and metrics.rows_read >= effective_limit:
                        break
        except KafkaConnectionError:
            raise
        finally:
            if not self.dry_run and self.kafka_client is not None:
                remaining = self.kafka_client.flush(timeout_sec=30.0)
                if remaining > 0:
                    metrics.kafka_errors += remaining
                    self.logger.error(
                        "%d message(s) were not confirmed before flush timeout.", remaining
                    )

        metrics.duration_seconds = time.perf_counter() - t_start
        metrics.stopped_early = self._stop_requested

        self.logger.info("Producer finished summary=%s", json.dumps(metrics.to_dict()))
        return metrics
