"""Strict HMAC-SHA256 pseudonymization for Silver Layer (Ticket B5).

- Uses deterministic HMAC-SHA256 implemented natively in Spark SQL JVM (`java_method`
  or pure Spark SQL RFC-2104 HMAC-SHA256 using built-in `sha2` + bitwise ops) OR Python
  stdlib `hmac` without leaking any secret to logs, tables, or Git.
- Pure Spark SQL implementation avoids Python worker crashes & overhead at scale!
- Missing/null/blank identifiers NEVER produce a shared hash (they stay SQL NULL).
"""

from __future__ import annotations

import hashlib
import hmac
import os

from pyspark.sql import Column
from pyspark.sql import functions as F

_INSECURE_PLACEHOLDERS = frozenset(
    {
        "change-me",
        "change_me",
        "change_me_with_a_secure_secret",
        "replace-with-random-64-hex-secret",
        "secret",
        "password",
        "test",
    }
)
MIN_SECRET_LENGTH = 32


class HmacSecretError(ValueError):
    """Raised when HMAC_SECRET_KEY is missing, empty, placeholder, or too short."""


def validate_hmac_secret(raw_secret: str | None, env_var: str = "HMAC_SECRET_KEY") -> bytes:
    """Validate secret hygiene without ever including the secret value in error messages."""
    if raw_secret is None:
        raise HmacSecretError(
            f"Missing required environment variable '{env_var}'. Configure it in .env."
        )
    cleaned = raw_secret.strip()
    if not cleaned:
        raise HmacSecretError(f"Environment variable '{env_var}' is empty.")
    if cleaned.lower() in _INSECURE_PLACEHOLDERS or "change_me" in cleaned.lower():
        raise HmacSecretError(
            f"Insecure placeholder value detected for '{env_var}'. Provide a real random secret."
        )
    if len(cleaned) < MIN_SECRET_LENGTH:
        raise HmacSecretError(
            f"Secret '{env_var}' is too short ({len(cleaned)} chars < {MIN_SECRET_LENGTH} minimum)."
        )
    return cleaned.encode("utf-8")


def load_hmac_secret(env_var: str = "HMAC_SECRET_KEY") -> bytes:
    """Load and validate HMAC secret strictly from environment variable."""
    return validate_hmac_secret(os.getenv(env_var), env_var=env_var)


def pseudonymize_value(value: object, secret: bytes) -> str | None:
    """Compute deterministic lowercase 64-char hex HMAC-SHA256 for a single non-null value.

    Returns `None` for `None` or blank strings so missing IDs never share a common hash.
    """
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return hmac.new(secret, text.encode("utf-8"), hashlib.sha256).hexdigest()


def pseudonymize_column(col_expr: Column, secret: bytes) -> Column:
    """Compute exact RFC-2104 HMAC-SHA256 in native Spark SQL (JVM, zero Python UDF).

    Returns NULL when input is NULL or blank/whitespace.
    Formula (RFC 2104, block size = 64 bytes for SHA-256):
      K' = SHA256(K) if len(K) > 64 else K, zero-padded to 64 bytes
      HMAC(K, m) = SHA256((K' XOR opad) || SHA256((K' XOR ipad) || m))
    """
    key_block = hashlib.sha256(secret).digest() if len(secret) > 64 else secret
    key_block = key_block.ljust(64, b"\x00")
    ipad_hex = bytes(b ^ 0x36 for b in key_block).hex()
    opad_hex = bytes(b ^ 0x5C for b in key_block).hex()

    trimmed = F.trim(col_expr.cast("string"))
    is_missing = col_expr.isNull() | (trimmed == F.lit(""))

    inner_hash = F.sha2(
        F.concat(F.unhex(F.lit(ipad_hex)), F.encode(trimmed, "UTF-8")),
        256,
    )
    outer_hash = F.sha2(
        F.concat(F.unhex(F.lit(opad_hex)), F.unhex(inner_hash)),
        256,
    )
    return F.when(is_missing, F.lit(None).cast("string")).otherwise(outer_hash)
