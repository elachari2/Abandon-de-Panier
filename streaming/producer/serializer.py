"""Validation and JSON serialization for raw REES46 e-commerce events (Ticket B1).

Strictly preserves the 9 real REES46 columns without inventing fields, imputing
fake values, computing ML features, or simulating `remove_from_cart`.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pandas as pd

REES46_FIELDS: tuple[str, ...] = (
    "event_time",
    "event_type",
    "product_id",
    "category_id",
    "category_code",
    "brand",
    "price",
    "user_id",
    "user_session",
)

# Real event types present in REES46 2019-Oct.csv (no simulated remove_from_cart).
ALLOWED_EVENT_TYPES: frozenset[str] = frozenset({"view", "cart", "purchase"})

# Accepted timestamp formats found in REES46 raw data.
_TIMESTAMP_FORMATS: tuple[str, ...] = (
    "%Y-%m-%d %H:%M:%S %Z",
    "%Y-%m-%d %H:%M:%S UTC",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%dT%H:%M:%SZ",
)


@dataclass(frozen=True)
class SerializedEvent:
    """Outcome of validating and serializing one raw REES46 CSV row."""

    is_valid: bool
    key: str | None
    payload: str | None
    errors: tuple[str, ...]
    raw_row: dict[str, Any]


def _is_missing(value: Any) -> bool:
    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _clean_optional_str(value: Any) -> str | None:
    if _is_missing(value):
        return None
    text = str(value).strip()
    return text if text else None


def _parse_strict_int(value: Any, field_name: str, errors: list[str], required: bool = True) -> int | None:
    if _is_missing(value):
        if required:
            errors.append(f"missing_{field_name}")
        return None
    if isinstance(value, bool):
        errors.append(f"invalid_{field_name}")
        return None
    try:
        if isinstance(value, float) and (not math.isfinite(value) or not value.is_integer()):
            errors.append(f"invalid_{field_name}")
            return None
        parsed = int(value)
    except (TypeError, ValueError):
        errors.append(f"invalid_{field_name}")
        return None
    if parsed <= 0:
        errors.append(f"non_positive_{field_name}")
        return None
    return parsed


def _parse_price(value: Any, errors: list[str]) -> float | None:
    if _is_missing(value):
        errors.append("missing_price")
        return None
    if isinstance(value, bool):
        errors.append("invalid_price")
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        errors.append("invalid_price")
        return None
    if not math.isfinite(parsed) or parsed < 0.0:
        errors.append("invalid_price")
        return None
    return round(parsed, 2)


def _validate_event_time(value: Any, errors: list[str]) -> str | None:
    raw = _clean_optional_str(value)
    if raw is None:
        errors.append("missing_event_time")
        return None
    for fmt in _TIMESTAMP_FORMATS:
        try:
            datetime.strptime(raw, fmt)
            return raw
        except ValueError:
            continue
    errors.append("invalid_event_time")
    return None


def _safe_raw_dict(row: dict[str, Any]) -> dict[str, Any]:
    """Convert raw row values to JSON-safe primitives for rejection logging."""
    safe: dict[str, Any] = {}
    for col in REES46_FIELDS:
        val = row.get(col)
        safe[col] = None if _is_missing(val) else str(val)
    return safe


def serialize_rees46_row(row: dict[str, Any]) -> SerializedEvent:
    """Validate a raw REES46 row and serialize it to JSON using only the 9 real fields.

    Partition key strategy:
    - Uses `user_session` verbatim when present and non-empty.
    - Leaves `key=None` explicitly when `user_session` is missing (never invents a session ID).
    """
    errors: list[str] = []

    event_time = _validate_event_time(row.get("event_time"), errors)

    event_type = _clean_optional_str(row.get("event_type"))
    if event_type is None:
        errors.append("missing_event_type")
    elif event_type not in ALLOWED_EVENT_TYPES:
        errors.append(f"invalid_event_type:{event_type}")

    product_id = _parse_strict_int(row.get("product_id"), "product_id", errors, required=True)
    category_id = _parse_strict_int(row.get("category_id"), "category_id", errors, required=False)
    category_code = _clean_optional_str(row.get("category_code"))
    brand = _clean_optional_str(row.get("brand"))
    price = _parse_price(row.get("price"), errors)
    user_id = _parse_strict_int(row.get("user_id"), "user_id", errors, required=True)
    user_session = _clean_optional_str(row.get("user_session"))

    raw_safe = _safe_raw_dict(row)

    if errors:
        return SerializedEvent(
            is_valid=False,
            key=user_session,
            payload=None,
            errors=tuple(errors),
            raw_row=raw_safe,
        )

    event_doc: dict[str, Any] = {
        "event_time": event_time,
        "event_type": event_type,
        "product_id": product_id,
        "category_id": category_id,
        "category_code": category_code,
        "brand": brand,
        "price": price,
        "user_id": user_id,
        "user_session": user_session,
    }

    try:
        payload = json.dumps(event_doc, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as exc:
        return SerializedEvent(
            is_valid=False,
            key=user_session,
            payload=None,
            errors=(f"serialization_error:{exc}",),
            raw_row=raw_safe,
        )

    return SerializedEvent(
        is_valid=True,
        key=user_session,
        payload=payload,
        errors=(),
        raw_row=raw_safe,
    )
