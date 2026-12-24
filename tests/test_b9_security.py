"""Unit tests for Security & RGPD module (Ticket B9)."""

from __future__ import annotations

import hashlib
import os
import unittest
from pathlib import Path
from unittest.mock import patch

from security.rgpd import audit_gitignore_and_env, get_hmac_secret, pseudonymize_identifier


class TestB9Security(unittest.TestCase):
    """Verify HMAC pseudonymization, secret guards, and .gitignore protection."""

    def test_hmac_pseudonymization_is_deterministic_and_not_plain_sha256(self) -> None:
        secret = b"unit-test-super-secret-key-2026"
        p1 = pseudonymize_identifier(541312140, secret=secret)
        p2 = pseudonymize_identifier("541312140", secret=secret)
        plain_sha256 = hashlib.sha256(b"541312140").hexdigest()

        self.assertEqual(p1, p2)
        self.assertEqual(len(p1), 64)
        self.assertNotEqual(p1, plain_sha256)

    def test_placeholder_or_missing_secret_raises(self) -> None:
        with patch.dict(os.environ, {"PSEUDONYMIZATION_HMAC_SECRET": "replace-with-random-64-hex-secret"}):
            with self.assertRaises(ValueError):
                get_hmac_secret()

    def test_gitignore_protects_env_files(self) -> None:
        audit = audit_gitignore_and_env(Path(__file__).resolve().parents[1])
        self.assertTrue(audit["gitignore_exists"])
        self.assertTrue(audit["env_ignored"])
        self.assertTrue(audit["env_example_present"])


if __name__ == "__main__":
    unittest.main()
