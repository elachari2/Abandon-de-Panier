"""Pure unit tests (mocked, no Docker/Kafka required) for Debezium CDC (Ticket B2)."""

from __future__ import annotations

import json
import unittest
from pathlib import Path

from infrastructure.debezium.cdc_validator import (
    parse_cdc_message,
    validate_connector_template,
)


class TestB2CdcUnit(unittest.TestCase):
    """Validate connector config hygiene and Debezium CDC message parsing."""

    def test_connector_template_valid_and_no_hardcoded_secret(self) -> None:
        template = json.loads(
            Path("infrastructure/debezium/postgres-products-connector.json").read_text(encoding="utf-8")
        )
        errors = validate_connector_template(template)
        self.assertEqual(errors, [])
        self.assertEqual(template["config"]["database.user"], "${PG_DEBEZIUM_USER}")
        self.assertEqual(template["config"]["database.password"], "${PG_DEBEZIUM_PASSWORD}")
        self.assertEqual(template["config"]["publication.autocreate.mode"], "disabled")
        self.assertEqual(template["config"]["database.sslmode"], "require")

    def test_connector_template_rejects_hardcoded_password(self) -> None:
        bad = {
            "name": "postgres-products-cdc",
            "config": {
                "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
                "database.hostname": "postgres",
                "database.port": "5432",
                "database.user": "${PG_DEBEZIUM_USER}",
                "database.password": "plaintext-secret",
                "database.dbname": "${POSTGRES_DB}",
                "topic.prefix": "cdc",
                "table.include.list": "public.products",
                "plugin.name": "pgoutput",
                "slot.name": "debezium_products_slot",
                "publication.name": "debezium_products_pub",
                "publication.autocreate.mode": "disabled",
            },
        }
        self.assertIn("hardcoded_database_password", validate_connector_template(bad))

    def test_connector_template_rejects_superuser_credentials(self) -> None:
        bad_sup = {
            "name": "postgres-products-cdc",
            "config": {
                "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
                "database.hostname": "postgres",
                "database.port": "5432",
                "database.user": "${POSTGRES_USER}",
                "database.password": "${POSTGRES_PASSWORD}",
                "database.dbname": "${POSTGRES_DB}",
                "topic.prefix": "cdc",
                "table.include.list": "public.products",
                "plugin.name": "pgoutput",
                "slot.name": "debezium_products_slot",
                "publication.name": "debezium_products_pub",
                "publication.autocreate.mode": "disabled",
            },
        }
        errs = validate_connector_template(bad_sup)
        self.assertIn("superuser_database_user_forbidden", errs)
        self.assertIn("superuser_database_password_forbidden", errs)

    def test_parse_create_update_delete_and_tombstone_envelopes(self) -> None:
        key = json.dumps({"schema": {"type": "struct"}, "payload": {"product_id": 999000001}})

        val_c = json.dumps(
            {
                "schema": {"type": "struct"},
                "payload": {
                    "before": None,
                    "after": {"product_id": 999000001, "brand": "b2", "price": 199.99},
                    "source": {"db": "ecommerce", "schema": "public", "table": "products", "lsn": 100},
                    "op": "c",
                    "ts_ms": 1700000000000,
                },
            }
        )
        msg_c = parse_cdc_message(key, val_c)
        self.assertFalse(msg_c.is_tombstone)
        self.assertTrue(msg_c.has_schema_envelope)
        self.assertEqual(msg_c.op, "c")
        self.assertEqual(msg_c.product_id, 999000001)
        self.assertIsNone(msg_c.before)
        self.assertEqual(msg_c.after["price"], 199.99)
        self.assertEqual(msg_c.source_table, "products")

        val_u = json.dumps(
            {
                "payload": {
                    "before": None,
                    "after": {"product_id": 999000001, "price": 249.99},
                    "source": {"db": "ecommerce", "schema": "public", "table": "products", "lsn": 101},
                    "op": "u",
                    "ts_ms": 1700000001000,
                }
            }
        )
        msg_u = parse_cdc_message(key, val_u)
        self.assertEqual(msg_u.op, "u")
        self.assertIsNone(msg_u.before)
        self.assertEqual(msg_u.after["price"], 249.99)

        val_d = json.dumps(
            {
                "payload": {
                    "before": {"product_id": 999000001},
                    "after": None,
                    "source": {"db": "ecommerce", "schema": "public", "table": "products", "lsn": 102},
                    "op": "d",
                    "ts_ms": 1700000002000,
                }
            }
        )
        msg_d = parse_cdc_message(key, val_d)
        self.assertEqual(msg_d.op, "d")
        self.assertIsNone(msg_d.after)
        self.assertEqual(msg_d.before["product_id"], 999000001)

        msg_tomb = parse_cdc_message(key, None)
        self.assertTrue(msg_tomb.is_tombstone)
        self.assertEqual(msg_tomb.product_id, 999000001)

    def test_parse_invalid_op_raises(self) -> None:
        key = json.dumps({"product_id": 1})
        val = json.dumps({"op": "x", "source": {}})
        with self.assertRaises(ValueError):
            parse_cdc_message(key, val)


if __name__ == "__main__":
    unittest.main()
