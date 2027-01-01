"""Explicit checkpoint directory management for Spark Structured Streaming (Ticket B3).

Each streaming query gets its own isolated checkpoint directory. Checkpoints are
NEVER deleted automatically and offsets are NEVER reset.
"""

from __future__ import annotations

from pathlib import Path

from streaming.spark.config import SparkStreamingConfig


def get_stream_checkpoint_dir(config: SparkStreamingConfig, stream_name: str) -> Path:
    """Return a unique, persistent checkpoint path for the named streaming query."""
    safe_name = stream_name.strip().lower().replace(" ", "_")
    if not safe_name:
        raise ValueError("stream_name must not be empty.")
    ckpt_path = config.checkpoint_base_dir / safe_name
    ckpt_path.mkdir(parents=True, exist_ok=True)
    return ckpt_path


def get_distinct_checkpoints(config: SparkStreamingConfig) -> dict[str, Path]:
    """Return isolated checkpoint directories for both B3 streams."""
    raw_dir = get_stream_checkpoint_dir(config, "raw_events")
    cdc_dir = get_stream_checkpoint_dir(config, "products_cdc")
    if raw_dir.resolve() == cdc_dir.resolve():
        raise RuntimeError("raw_events and products_cdc must use distinct checkpoint directories.")
    return {"raw_events": raw_dir, "products_cdc": cdc_dir}
