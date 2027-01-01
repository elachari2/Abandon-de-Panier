"""Idempotently register the read-only Gold SQLite serving DB & datasets in Superset.

Runs inside `panier-abandon-superset`. Verifies that SELECT succeeds on all Gold
tables and that write operations (CREATE/INSERT) are physically blocked (`:ro`).
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

DB_NAME = "Panier Abandon Gold (Read-Only)"
SERVING_PATH = Path("/opt/lakehouse/serving/gold_bi.sqlite")
SQLALCHEMY_URI = f"sqlite:////{str(SERVING_PATH).lstrip('/')}?mode=ro"
TABLES = (
    "gold_funnel_cube",
    "gold_session_features",
    "gold_kpi_hourly",
    "gold_ml_model_metrics",
)


def verify_physical_readonly() -> dict[str, object]:
    """Verify SQLite file is readable and physically rejects write attempts."""
    if not SERVING_PATH.is_file():
        raise FileNotFoundError(f"Serving DB not found at {SERVING_PATH}")

    counts: dict[str, int] = {}
    conn = sqlite3.connect(f"file:{SERVING_PATH}?mode=ro", uri=True)
    try:
        for tbl in TABLES:
            counts[tbl] = int(conn.execute(f'SELECT COUNT(*) FROM "{tbl}"').fetchone()[0])
    finally:
        conn.close()

    write_blocked = False
    write_error = ""
    try:
        wconn = sqlite3.connect(str(SERVING_PATH))
        try:
            wconn.execute("CREATE TABLE _ro_probe (x INTEGER)")
        finally:
            wconn.close()
    except sqlite3.OperationalError as exc:
        write_blocked = True
        write_error = str(exc)

    if not write_blocked:
        raise RuntimeError("SECURITY FAILURE: write succeeded on supposedly read-only serving DB!")

    return {
        "serving_path": str(SERVING_PATH),
        "table_counts": counts,
        "write_blocked": write_blocked,
        "write_error": write_error,
    }


def register_in_superset() -> dict[str, object]:
    from superset.app import create_app

    app = create_app()
    with app.app_context():
        from superset import db
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.core import Database

        database = db.session.query(Database).filter_by(database_name=DB_NAME).first()
        created_db = False
        if database is None:
            database = Database(database_name=DB_NAME)
            created_db = True

        database.sqlalchemy_uri = SQLALCHEMY_URI
        database.allow_dml = False
        database.allow_ctas = False
        database.allow_cvas = False
        database.expose_in_sqllab = True
        database.allow_run_async = False
        database.extra = json.dumps({"allows_virtual_table_explore": True})

        db.session.add(database)
        db.session.commit()

        registered_tables: list[dict[str, object]] = []
        for tbl_name in TABLES:
            tbl = (
                db.session.query(SqlaTable)
                .filter_by(database_id=database.id, table_name=tbl_name)
                .first()
            )
            created_tbl = False
            if tbl is None:
                tbl = SqlaTable(database_id=database.id, table_name=tbl_name)
                db.session.add(tbl)
                db.session.commit()
                created_tbl = True
            tbl.fetch_metadata()
            db.session.commit()
            registered_tables.append(
                {
                    "table_name": tbl_name,
                    "dataset_id": int(tbl.id),
                    "columns_count": len(tbl.columns),
                    "created": created_tbl,
                }
            )

        # Verify live SQLAlchemy query execution through Superset's Database engine
        from sqlalchemy import text

        sqla_results: dict[str, object] = {}
        with database.get_sqla_engine() as eng:
            with eng.connect() as conn:
                sqla_results["gold_funnel_cube_count"] = int(
                    conn.execute(text("SELECT COUNT(*) FROM gold_funnel_cube")).scalar()
                )
                sqla_results["gold_kpi_hourly_row"] = [
                    dict(r._mapping)
                    for r in conn.execute(
                        text(
                            "SELECT hour_timestamp, views_count, cart_count, purchase_count, "
                            "active_sessions, sessions_with_cart, converted_sessions, conversion_rate "
                            "FROM gold_kpi_hourly"
                        )
                    ).fetchall()
                ]
                sqla_results["gold_ml_test_row"] = [
                    dict(r._mapping)
                    for r in conn.execute(
                        text(
                            "SELECT model_family, split_name, roc_auc, pr_auc "
                            "FROM gold_ml_model_metrics WHERE split_name='test'"
                        )
                    ).fetchall()
                ]

        return {
            "database_id": int(database.id),
            "database_name": DB_NAME,
            "sqlalchemy_uri": SQLALCHEMY_URI,
            "allow_dml": bool(database.allow_dml),
            "created_db": created_db,
            "datasets": registered_tables,
            "sqla_live_queries": sqla_results,
        }


def main() -> int:
    ro = verify_physical_readonly()
    reg = register_in_superset()
    print(json.dumps({"readonly_check": ro, "superset_registration": reg}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
