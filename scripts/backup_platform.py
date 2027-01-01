"""Encrypted backup & restore verification tool for PANIER ABANDON (Ticket B11 Lot P2).

Backs up non-destructively:
  1. PostgreSQL databases (`ecommerce`, `airflow`, `mlflow`) via `pg_dump`.
  2. Delta Lake & Gold BI serving (`/opt/lakehouse` archive from `panier-abandon-spark-b3`).
  3. MLflow artifacts (`/mlflow/artifacts` archive from `panier-abandon-mlflow`).

Encrypts the combined archive with Fernet (AES-128-CBC + HMAC-SHA256) using
`BACKUP_ENCRYPTION_KEY` from `.env` (never stored in code or printed), writes a
SHA-256 manifest under `backups/` (ignored by `.gitignore`), and optionally runs
`--verify-restore` to decrypt into a temporary directory and verify archive integrity.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from cryptography.fernet import Fernet
from dotenv import load_dotenv


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _docker_bin() -> str:
    candidates = [
        shutil.which("docker"),
        r"C:\Users\LAPTOP\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe",
    ]
    for c in candidates:
        if c and Path(c).is_file():
            return c
    raise FileNotFoundError("docker CLI not found on PATH.")


def _run_capture_bytes(cmd: list[str]) -> bytes:
    proc = subprocess.run(cmd, capture_output=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"Command failed (rc={proc.returncode}): {' '.join(cmd[:5])} -> "
            f"{proc.stderr.decode('utf-8', errors='replace')[:400]}"
        )
    return proc.stdout


def create_encrypted_backup(
    output_dir: Path,
    verify_restore: bool = True,
) -> dict[str, Any]:
    load_dotenv()
    raw_key = os.getenv("BACKUP_ENCRYPTION_KEY", "").strip()
    if not raw_key:
        raise ValueError("Missing BACKUP_ENCRYPTION_KEY in untracked .env file.")
    fernet = Fernet(raw_key.encode("utf-8"))

    docker = _docker_bin()
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output_dir.mkdir(parents=True, exist_ok=True)
    enc_path = output_dir / f"panier_abandon_backup_{ts}.tar.gz.enc"
    manifest_path = output_dir / f"panier_abandon_backup_{ts}.manifest.json"

    items_backed_up: dict[str, int] = {}

    with tempfile.TemporaryDirectory(prefix="pa_backup_") as td:
        stage = Path(td)
        pg_dir = stage / "postgres"
        pg_dir.mkdir()

        # 1. Dump all 3 isolated PostgreSQL databases cleanly (read-only pg_dump)
        for db_name in ("ecommerce", "airflow", "mlflow"):
            dump_bytes = _run_capture_bytes(
                [docker, "exec", "abandon-de-panier-main-postgres-1", "pg_dump", "-U", "ecommerce", db_name]
            )
            out_sql = pg_dir / f"{db_name}.sql"
            out_sql.write_bytes(dump_bytes)
            items_backed_up[f"postgres/{db_name}.sql"] = len(dump_bytes)

        # 2. Archive /opt/lakehouse (Bronze, Silver, Gold, Serving SQLite, B7 model)
        lh_tar = _run_capture_bytes(
            [docker, "exec", "panier-abandon-spark-b3", "tar", "-czf", "-", "-C", "/opt", "lakehouse"]
        )
        (stage / "lakehouse.tar.gz").write_bytes(lh_tar)
        items_backed_up["lakehouse.tar.gz"] = len(lh_tar)

        # 3. Archive /mlflow/artifacts
        mlf_tar = _run_capture_bytes(
            [docker, "exec", "panier-abandon-mlflow", "tar", "-czf", "-", "-C", "/mlflow", "artifacts"]
        )
        (stage / "mlflow_artifacts.tar.gz").write_bytes(mlf_tar)
        items_backed_up["mlflow_artifacts.tar.gz"] = len(mlf_tar)

        # Pack into a single archive then encrypt with Fernet
        plain_tar = stage / "bundle.tar.gz"
        with tarfile.open(plain_tar, "w:gz") as tf:
            for item in sorted(stage.iterdir()):
                if item.name != "bundle.tar.gz":
                    tf.add(item, arcname=item.name)

        plain_sha256 = _sha256_file(plain_tar)
        encrypted_bytes = fernet.encrypt(plain_tar.read_bytes())
        enc_path.write_bytes(encrypted_bytes)
        enc_sha256 = _sha256_file(enc_path)

    restore_check: dict[str, Any] = {"performed": False}
    if verify_restore:
        restore_check = verify_encrypted_backup(enc_path, expected_plain_sha256=plain_sha256)

    manifest = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "cipher": "Fernet (AES-128-CBC + HMAC-SHA256)",
        "encrypted_file": enc_path.name,
        "encrypted_size_bytes": int(enc_path.stat().st_size),
        "encrypted_sha256": enc_sha256,
        "plaintext_sha256": plain_sha256,
        "contents_bytes": items_backed_up,
        "restore_verification": restore_check,
    }
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def verify_encrypted_backup(
    enc_path: Path,
    expected_plain_sha256: str | None = None,
) -> dict[str, Any]:
    """Decrypt archive in-memory/tempdir and verify integrity without overwriting live data."""
    load_dotenv()
    raw_key = os.getenv("BACKUP_ENCRYPTION_KEY", "").strip()
    if not raw_key:
        raise ValueError("Missing BACKUP_ENCRYPTION_KEY in .env.")
    fernet = Fernet(raw_key.encode("utf-8"))

    decrypted = fernet.decrypt(enc_path.read_bytes())
    actual_sha = hashlib.sha256(decrypted).hexdigest()
    sha_ok = (expected_plain_sha256 is None) or (actual_sha == expected_plain_sha256)

    with tempfile.TemporaryDirectory(prefix="pa_restore_verify_") as td:
        tmp_tar = Path(td) / "restored.tar.gz"
        tmp_tar.write_bytes(decrypted)
        with tarfile.open(tmp_tar, "r:gz") as tf:
            members = sorted(tf.getnames())

    expected_required = {
        "postgres/ecommerce.sql",
        "postgres/airflow.sql",
        "postgres/mlflow.sql",
        "lakehouse.tar.gz",
        "mlflow_artifacts.tar.gz",
    }
    missing = sorted(expected_required.difference(members))
    return {
        "performed": True,
        "decryption_ok": True,
        "sha256_matched": sha_ok,
        "members_count": len(members),
        "missing_required_members": missing,
        "restore_valid": sha_ok and len(missing) == 0,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Encrypted platform backup & restore check (B11).")
    parser.add_argument("--output-dir", default="backups", help="Destination directory (gitignored).")
    parser.add_argument("--no-verify", action="store_true", help="Skip restore decryption test.")
    args = parser.parse_args(argv)

    result = create_encrypted_backup(Path(args.output_dir), verify_restore=not args.no_verify)
    print(json.dumps(result, indent=2))
    if not args.no_verify and not result["restore_verification"]["restore_valid"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
