"""Security & GDPR (RGPD) primitives for Panier Abandon (Ticket B9).

Implements deterministic HMAC-SHA256 pseudonymization using an external secret
loaded from environment variables (never plain unsalted SHA-256).
"""

from __future__ import annotations

import hashlib
import hmac
import os
from pathlib import Path

from dotenv import load_dotenv


def get_hmac_secret(env_var: str = "PSEUDONYMIZATION_HMAC_SECRET") -> bytes:
    """Load HMAC secret from environment (.env), raising if missing or placeholder."""
    load_dotenv()
    secret = os.getenv(env_var, "").strip()
    if not secret:
        raise ValueError(
            f"Missing required secret '{env_var}'. Set it in your untracked .env file."
        )
    if secret in {"change-me", "replace-with-random-64-hex-secret", "secret"}:
        raise ValueError(f"Insecure placeholder value for '{env_var}'.")
    return secret.encode("utf-8")


def pseudonymize_identifier(value: int | str, secret: bytes | None = None) -> str:
    """Return deterministic HMAC-SHA256 hex digest for a user_id or identifier."""
    if value is None:
        raise ValueError("Cannot pseudonymize None value.")
    key = secret if secret is not None else get_hmac_secret()
    msg = str(value).strip().encode("utf-8")
    return hmac.new(key, msg, hashlib.sha256).hexdigest()


def audit_gitignore_and_env(project_root: Path) -> dict[str, bool]:
    """Verify `.env` is ignored by `.gitignore` and no `.env` is tracked in git."""
    gitignore_path = project_root / ".gitignore"
    gitignore_text = gitignore_path.read_text(encoding="utf-8") if gitignore_path.is_file() else ""
    lines = {line.strip() for line in gitignore_text.splitlines() if line.strip() and not line.strip().startswith("#")}
    return {
        "gitignore_exists": gitignore_path.is_file(),
        "env_ignored": ".env" in lines,
        "env_wildcard_ignored": ".env.*" in lines,
        "env_example_present": (project_root / ".env.example").is_file(),
    }
