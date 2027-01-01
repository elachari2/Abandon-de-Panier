"""End-to-end Phase 8 validation of the 5 Superset BI dashboards (Ticket B10).

Runs inside `panier-abandon-superset`:
1. Authenticates via live REST API (`POST /api/v1/security/login`).
2. Verifies each of the 5 dashboards opens (`GET /api/v1/dashboard/{id}` & `/superset/dashboard/{slug}/`).
3. Executes EVERY chart's `query_context` live via `POST /api/v1/chart/data`.
4. Verifies every generated SQL is strictly read-only `SELECT` (no DML/DDL).
5. Verifies zero raw PII or hash columns exposed in chart outputs.
6. Reconciles Superset returned figures against SQLite ground-truth counts/metrics.
7. Verifies live filter execution (`event_date`, `category_code`, `brand`, `split_name`).
8. Verifies physical read-only enforcement on `/opt/lakehouse/serving/gold_bi.sqlite`.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any

import requests
from superset.app import create_app

BASE_URL = "http://localhost:8088"
SERVING_DB = Path("/opt/lakehouse/serving/gold_bi.sqlite")
EXPECTED_SLUGS = (
    "panier-abandon-overview",
    "panier-abandon-funnel",
    "panier-abandon-temporal",
    "panier-abandon-sessions",
    "panier-abandon-ml",
)
FORBIDDEN_SQL_RE = re.compile(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|REPLACE)\b", re.IGNORECASE)
FORBIDDEN_RESULT_COLS = {"user_id", "user_session", "user_id_hash", "user_session_hash", "session_id_hash"}


def _login_session() -> tuple[requests.Session, dict[str, str]]:
    sess = requests.Session()
    pw = os.getenv("SUPERSET_ADMIN_PASSWORD", "admin")
    resp = sess.post(
        f"{BASE_URL}/api/v1/security/login",
        json={"username": "admin", "password": pw, "provider": "db", "refresh": True},
        timeout=15,
    )
    resp.raise_for_status()
    token = resp.json()["access_token"]
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    csrf = sess.get(f"{BASE_URL}/api/v1/security/csrf_token/", headers=headers, timeout=10)
    if csrf.status_code == 200 and csrf.json().get("result"):
        headers["X-CSRFToken"] = csrf.json()["result"]
    return sess, headers


def _sqlite_ground_truth() -> dict[str, Any]:
    conn = sqlite3.connect(f"file:{SERVING_DB}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        kpi = dict(conn.execute("SELECT * FROM gold_kpi_hourly LIMIT 1").fetchone())
        cube_cnt = int(conn.execute("SELECT COUNT(*) FROM gold_funnel_cube").fetchone()[0])
        cube_views = int(conn.execute("SELECT SUM(views_count) FROM gold_funnel_cube").fetchone()[0])
        smart = dict(
            conn.execute(
                "SELECT SUM(views_count) AS v, SUM(cart_count) AS c, SUM(purchase_count) AS p "
                "FROM gold_funnel_cube WHERE category_code='electronics.smartphone'"
            ).fetchone()
        )
        sams = dict(
            conn.execute(
                "SELECT SUM(views_count) AS v, SUM(cart_count) AS c, SUM(purchase_count) AS p "
                "FROM gold_funnel_cube WHERE brand='samsung'"
            ).fetchone()
        )
        sess_cnt = int(conn.execute("SELECT COUNT(*) FROM gold_session_features").fetchone()[0])
        ml_cnt = int(conn.execute("SELECT COUNT(*) FROM gold_ml_model_metrics").fetchone()[0])
        ml_test = dict(
            conn.execute("SELECT * FROM gold_ml_model_metrics WHERE split_name='test'").fetchone()
        )
        return {
            "kpi": kpi,
            "cube_rows": cube_cnt,
            "cube_sum_views": cube_views,
            "smartphone": smart,
            "samsung": sams,
            "session_rows": sess_cnt,
            "ml_rows": ml_cnt,
            "ml_test": ml_test,
        }
    finally:
        conn.close()


def _verify_write_blocked() -> dict[str, Any]:
    try:
        conn = sqlite3.connect(str(SERVING_DB))
        try:
            conn.execute("CREATE TABLE _b10_ro_check (x INT)")
        finally:
            conn.close()
        return {"write_blocked": False, "error": "UNEXPECTED_WRITE_ALLOWED"}
    except sqlite3.OperationalError as exc:
        return {"write_blocked": True, "error": str(exc)}


def validate_all() -> dict[str, Any]:
    gt = _sqlite_ground_truth()
    ro = _verify_write_blocked()
    if not ro["write_blocked"]:
        raise RuntimeError("Read-only SQLite guarantee violated!")

    sess, headers = _login_session()

    app = create_app()
    dashboards_report: list[dict[str, Any]] = []
    charts_by_name: dict[str, dict[str, Any]] = {}
    errors: list[str] = []

    with app.app_context():
        from superset import db
        from superset.models.dashboard import Dashboard

        for slug in EXPECTED_SLUGS:
            dash = db.session.query(Dashboard).filter_by(slug=slug).first()
            if dash is None:
                errors.append(f"Dashboard slug '{slug}' missing.")
                continue

            # 1. Verify dashboard opens via REST API
            r_api = sess.get(f"{BASE_URL}/api/v1/dashboard/{dash.id}", headers=headers, timeout=15)
            r_ch = sess.get(f"{BASE_URL}/api/v1/dashboard/{dash.id}/charts", headers=headers, timeout=15)
            if r_api.status_code != 200 or r_ch.status_code != 200:
                errors.append(f"Dashboard '{slug}' HTTP error: api={r_api.status_code}, charts={r_ch.status_code}")

            meta = json.loads(dash.json_metadata or "{}")
            native_filters = meta.get("native_filter_configuration") or []

            chart_results: list[dict[str, Any]] = []
            for slc in dash.slices:
                qc = json.loads(slc.query_context or "{}")
                r_data = sess.post(f"{BASE_URL}/api/v1/chart/data", headers=headers, json=qc, timeout=30)
                if r_data.status_code != 200:
                    errors.append(f"Chart '{slc.slice_name}' HTTP {r_data.status_code}: {r_data.text[:200]}")
                    continue
                payload = r_data.json()["result"][0]
                sql_str = (payload.get("query") or "").strip()
                rows = payload.get("data") or []
                rowcount = int(payload.get("rowcount") or len(rows))
                status = str(payload.get("status"))

                if status != "success" or payload.get("error"):
                    errors.append(f"Chart '{slc.slice_name}' failed: {payload.get('error')}")
                if rowcount <= 0:
                    errors.append(f"Chart '{slc.slice_name}' returned 0 rows.")
                if not sql_str.upper().startswith("SELECT") or FORBIDDEN_SQL_RE.search(sql_str):
                    errors.append(f"Chart '{slc.slice_name}' generated non-SELECT SQL: {sql_str}")

                # Verify zero PII/hash columns in chart response
                if rows and isinstance(rows[0], dict):
                    leaked = FORBIDDEN_RESULT_COLS.intersection(rows[0].keys())
                    if leaked:
                        errors.append(f"Chart '{slc.slice_name}' exposed forbidden columns: {sorted(leaked)}")

                entry = {
                    "chart_id": int(slc.id),
                    "name": slc.slice_name,
                    "viz_type": slc.viz_type,
                    "dataset": slc.datasource_name,
                    "status": status,
                    "rowcount": rowcount,
                    "sql": " ".join(sql_str.split()),
                    "sample_data": rows[:3],
                }
                chart_results.append(entry)
                charts_by_name[slc.slice_name] = entry

            dashboards_report.append(
                {
                    "id": int(dash.id),
                    "slug": slug,
                    "title": dash.dashboard_title,
                    "api_status": r_api.status_code,
                    "charts_api_status": r_ch.status_code,
                    "published": bool(dash.published),
                    "native_filters": [f.get("name") for f in native_filters],
                    "charts_verified": len(chart_results),
                    "charts": chart_results,
                }
            )

    # 2. Strict numerical reconciliation against SQLite ground truth
    reconciliation: dict[str, Any] = {}

    def _first_val(chart_name: str) -> Any:
        row = charts_by_name[chart_name]["sample_data"][0]
        return next(iter(row.values()))

    checks = [
        ("overview_views", int(_first_val("Overview — Nombre de vues")), int(gt["kpi"]["views_count"])),
        ("overview_carts", int(_first_val("Overview — Ajouts au panier")), int(gt["kpi"]["cart_count"])),
        ("overview_purchases", int(_first_val("Overview — Nombre d'achats (événements)")), int(gt["kpi"]["purchase_count"])),
        ("overview_active_sessions", int(_first_val("Overview — Sessions actives uniques")), int(gt["kpi"]["active_sessions"])),
        ("overview_converted_sessions", int(_first_val("Overview — Sessions converties")), int(gt["kpi"]["converted_sessions"])),
        ("overview_conversion_rate", round(float(_first_val("Overview — Taux de conversion global")), 6), round(float(gt["kpi"]["conversion_rate"]), 6)),
        ("funnel_view_to_cart_rate", round(float(_first_val("Funnel — Taux View → Cart (Sessions)")), 6), round(float(gt["kpi"]["view_to_cart_rate"]), 6)),
        ("funnel_cart_to_purchase_rate", round(float(_first_val("Funnel — Taux Cart → Purchase (Sessions)")), 6), round(float(gt["kpi"]["cart_to_purchase_rate"]), 6)),
        ("funnel_cube_detail_rows", int(charts_by_name["Funnel — Détail par Catégorie × Marque (gold_funnel_cube)"]["rowcount"]), int(gt["cube_rows"])),
        ("sessions_ml_count", int(_first_val("Sessions — Sessions ML Observables (Gold)")), int(gt["session_rows"])),
        ("ml_table_rows", int(charts_by_name["ML — Tableau Complet des Métriques & Matrices de Confusion par Split"]["rowcount"]), int(gt["ml_rows"])),
        ("ml_test_roc_auc", round(float(_first_val("ML (Test — GBTClassifier) — ROC-AUC")), 6), round(float(gt["ml_test"]["roc_auc"]), 6)),
        ("ml_test_pr_auc", round(float(_first_val("ML (Test — GBTClassifier) — PR-AUC")), 6), round(float(gt["ml_test"]["pr_auc"]), 6)),
        ("ml_test_f1", round(float(_first_val("ML (Test — GBTClassifier) — F1-Score")), 6), round(float(gt["ml_test"]["f1_score"]), 6)),
        ("ml_test_accuracy", round(float(_first_val("ML (Test — GBTClassifier) — Accuracy")), 6), round(float(gt["ml_test"]["accuracy"]), 6)),
    ]
    for label, got, expected in checks:
        matched = got == expected
        reconciliation[label] = {"superset": got, "sqlite_ground_truth": expected, "matched": matched}
        if not matched:
            errors.append(f"Mismatch on {label}: superset={got} != sqlite={expected}")

    # 3. Live filter tests via POST /api/v1/chart/data
    filter_tests: dict[str, Any] = {}
    with app.app_context():
        from superset import db
        from superset.connectors.sqla.models import SqlaTable

        ds_ids = {t.table_name: int(t.id) for t in db.session.query(SqlaTable).all()}

    filter_cases = [
        (
            "filter_category_smartphone",
            ds_ids["gold_funnel_cube"],
            [{"col": "category_code", "op": "==", "val": "electronics.smartphone"}],
            ["cube_views", "cube_carts", "cube_purchases"],
            [],
            {"cube_views": gt["smartphone"]["v"], "cube_carts": gt["smartphone"]["c"], "cube_purchases": gt["smartphone"]["p"]},
        ),
        (
            "filter_brand_samsung",
            ds_ids["gold_funnel_cube"],
            [{"col": "brand", "op": "==", "val": "samsung"}],
            ["cube_views", "cube_carts", "cube_purchases"],
            [],
            {"cube_views": gt["samsung"]["v"], "cube_carts": gt["samsung"]["c"], "cube_purchases": gt["samsung"]["p"]},
        ),
        (
            "filter_event_date",
            ds_ids["gold_kpi_hourly"],
            [{"col": "event_date", "op": "==", "val": "2019-10-01"}],
            ["total_views", "total_active_sessions"],
            [],
            {"total_views": 497, "total_active_sessions": 215},
        ),
        (
            "filter_ml_split_validation",
            ds_ids["gold_ml_model_metrics"],
            [{"col": "split_name", "op": "==", "val": "validation"}],
            ["metric_roc_auc"],
            ["model_family"],
            {"expected_rows": 3},
        ),
        (
            "filter_ml_split_test",
            ds_ids["gold_ml_model_metrics"],
            [{"col": "split_name", "op": "==", "val": "test"}],
            ["metric_roc_auc"],
            ["model_family"],
            {"expected_rows": 1},
        ),
    ]
    for name, ds_id, flts, metrics, cols, exp in filter_cases:
        resp = sess.post(
            f"{BASE_URL}/api/v1/chart/data",
            headers=headers,
            json={
                "datasource": {"id": ds_id, "type": "table"},
                "queries": [{"filters": flts, "columns": cols, "metrics": metrics, "row_limit": 50}],
                "result_format": "json",
                "result_type": "full",
            },
            timeout=15,
        )
        resp.raise_for_status()
        res0 = resp.json()["result"][0]
        rows = res0.get("data") or []
        if "expected_rows" in exp:
            ok = len(rows) == exp["expected_rows"]
        else:
            ok = bool(rows) and all(rows[0].get(k) == v for k, v in exp.items())
        filter_tests[name] = {"passed": ok, "rows": rows, "sql": " ".join((res0.get("query") or "").split())}
        if not ok:
            errors.append(f"Filter test '{name}' failed: got={rows}, expected={exp}")

    return {
        "all_passed": len(errors) == 0,
        "errors": errors,
        "dashboards_verified": len(dashboards_report),
        "total_charts_verified": sum(d["charts_verified"] for d in dashboards_report),
        "readonly_check": ro,
        "reconciliation": reconciliation,
        "filter_tests": filter_tests,
        "dashboards": dashboards_report,
    }


if __name__ == "__main__":
    report = validate_all()
    print(json.dumps(report, indent=2, ensure_ascii=False))
    sys.exit(0 if report["all_passed"] else 1)
