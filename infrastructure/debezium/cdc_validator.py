"""Pure-Python validation helpers for Debezium PostgreSQL CDC config and messages (B2)."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

REQUIRED_CONNECTOR_KEYS: tuple[str, ...] = (
    "connector.class",
    "database.hostname",
    "database.port",
    "database.user",
    "database.password",
    "database.dbname",
    "topic.prefix",
    "table.include.list",
    "plugin.name",
    "slot.name",
    "publication.name",
)

VALID_CDC_OPS: frozenset[str] = frozenset({"c", "u", "d", "r"})


@dataclass(frozen=True)
class ParsedCdcMessage:
    """Normalized representation of a Debezium CDC Kafka message."""

    is_tombstone: bool
    product_id: int | None
    op: str | None
    before: dict[str, Any] | None
    after: dict[str, Any] | None
    source_table: str | None
    source_schema: str | None
    source_db: str | None
    ts_ms: int | None
    lsn: int | None
    has_schema_envelope: bool


def validate_connector_template(doc: dict[str, Any]) -> list[str]:
    """Validate Debezium connector JSON template (must use env placeholders, no secrets)."""
    errors: list[str] = []
    if not doc.get("name"):
        errors.append("missing_connector_name")
    cfg = doc.get("config")
    if not isinstance(cfg, dict):
        errors.append("missing_config_dict")
        return errors

    for key in REQUIRED_CONNECTOR_KEYS:
        if not cfg.get(key):
            errors.append(f"missing_config_key:{key}")

    if cfg.get("connector.class") != "io.debezium.connector.postgresql.PostgresConnector":
        errors.append("unexpected_connector_class")
    if cfg.get("topic.prefix") != "cdc":
        errors.append("unexpected_topic_prefix")
    if cfg.get("table.include.list") != "public.products":
        errors.append("unexpected_table_include_list")
    if cfg.get("plugin.name") != "pgoutput":
        errors.append("unexpected_plugin_name")

    user = str(cfg.get("database.user", ""))
    if user in {"${POSTGRES_USER}", "ecommerce", "postgres"}:
        errors.append("superuser_database_user_forbidden")

    pwd = str(cfg.get("database.password", ""))
    if pwd and not (pwd.startswith("${") and pwd.endswith("}")):
        errors.append("hardcoded_database_password")
    if pwd == "${POSTGRES_PASSWORD}":
        errors.append("superuser_database_password_forbidden")

    if cfg.get("publication.autocreate.mode") == "filtered" and user == "${PG_DEBEZIUM_USER}":
        errors.append("incompatible_publication_autocreate_for_least_privilege")

    return errors


def _unwrap_envelope(obj: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """Handle both schemas.enable=true (`{schema, payload}`) and schemas.enable=false."""
    if "payload" in obj and isinstance(obj["payload"], dict):
        return obj["payload"], "schema" in obj
    return obj, False


def parse_cdc_message(raw_key: str | bytes | None, raw_value: str | bytes | None) -> ParsedCdcMessage:
    """Parse a Debezium CDC key/value pair into a normalized dataclass.

    Supports both full `{schema, payload}` envelopes (actual Debezium Connect 3.0 default)
    and unwrapped JSON payloads.
    """
    product_id: int | None = None
    has_schema_envelope = False

    if raw_key is not None:
        key_text = raw_key.decode("utf-8") if isinstance(raw_key, bytes) else raw_key
        key_obj = json.loads(key_text)
        key_payload, key_has_schema = _unwrap_envelope(key_obj)
        has_schema_envelope = has_schema_envelope or key_has_schema
        if key_payload.get("product_id") is not None:
            product_id = int(key_payload["product_id"])

    if raw_value is None or (isinstance(raw_value, (str, bytes)) and len(raw_value) == 0):
        return ParsedCdcMessage(
            is_tombstone=True,
            product_id=product_id,
            op=None,
            before=None,
            after=None,
            source_table=None,
            source_schema=None,
            source_db=None,
            ts_ms=None,
            lsn=None,
            has_schema_envelope=has_schema_envelope,
        )

    val_text = raw_value.decode("utf-8") if isinstance(raw_value, bytes) else raw_value
    val_obj = json.loads(val_text)
    payload, val_has_schema = _unwrap_envelope(val_obj)
    has_schema_envelope = has_schema_envelope or val_has_schema

    op = payload.get("op")
    if op not in VALID_CDC_OPS:
        raise ValueError(f"Unsupported CDC op: {op!r}")

    source = payload.get("source") or {}
    before = payload.get("before")
    after = payload.get("after")
    if product_id is None:
        candidate = (after or {}).get("product_id") or (before or {}).get("product_id")
        if candidate is not None:
            product_id = int(candidate)

    return ParsedCdcMessage(
        is_tombstone=False,
        product_id=product_id,
        op=op,
        before=before if isinstance(before, dict) else None,
        after=after if isinstance(after, dict) else None,
        source_table=source.get("table"),
        source_schema=source.get("schema"),
        source_db=source.get("db"),
        ts_ms=int(payload["ts_ms"]) if payload.get("ts_ms") is not None else None,
        lsn=int(source["lsn"]) if source.get("lsn") is not None else None,
        has_schema_envelope=has_schema_envelope,
    )
