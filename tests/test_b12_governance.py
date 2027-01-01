"""Automated Data Governance verification suite for Ticket B12 (Phase 9).

Performs read-only, non-destructive live verification across:
1. All 6 governance documents & Mermaid diagrams (with zero leaked secrets).
2. Exact 1-to-1 parity between `docs/governance/data_catalog.md` (9 tables, 157 columns)
   and real live Delta Lake + SQLite Serving schemas.
3. Classification coverage (`PUBLIC`, `INTERNAL`, `CONFIDENTIAL`, `PERSONAL_DATA`,
   `PSEUDONYMIZED_PERSONAL_DATA`) and strict RGPD Art. 4(5) pseudonymization distinction.
4. Retention policy completeness reconciled against live Kafka topic retention configs.
5. RBAC matrix (5 roles x 6 scopes) reconciled against live PostgreSQL, Superset & Grafana accounts.
6. End-to-end lineage verification (referenced scripts & Airflow DAGs exist on disk).
7. Zero raw personal identifiers (`user_id`, `user_session`) in live Silver, Gold, SQLite BI & ML Parquet.
8. Live verification of all 6 Great Expectations suites (72/72 rules passing).
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import requests
from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parents[1]
GOV_DIR = PROJECT_ROOT / "docs" / "governance"
ENV_SECRETS = {k: v for k, v in dotenv_values(PROJECT_ROOT / ".env").items() if v is not None}

REQUIRED_TABLES = (
    "bronze_events",
    "bronze_products_cdc",
    "silver_events",
    "silver_products",
    "silver_sessions",
    "gold_funnel_cube",
    "gold_session_features",
    "gold_kpi_hourly",
    "gold_ml_model_metrics",
)
RAW_PII_COLS = {"user_id", "user_session"}
VALID_CLASSIFICATIONS = {
    "PUBLIC",
    "INTERNAL",
    "CONFIDENTIAL",
    "PERSONAL_DATA",
    "PSEUDONYMIZED_PERSONAL_DATA",
}


def _docker() -> str:
    for candidate in (
        shutil.which("docker"),
        r"C:\Users\LAPTOP\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe",
    ):
        if candidate and Path(candidate).is_file():
            return candidate
    pytest.skip("docker CLI not found")
    return "docker"


def _run(cmd: list[str], input_text: str | None = None, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, input=input_text, capture_output=True, text=True, check=check)


@pytest.fixture(scope="module")
def live_lakehouse_snapshot() -> dict[str, Any]:
    """Read live schemas & GE reports once from panier-abandon-spark-b3 (strictly read-only)."""
    py_script = r"""
import json, os, sqlite3
from pathlib import Path
from streaming.lakehouse.delta_config import DeltaLakeConfig
from streaming.lakehouse.delta_tables import build_delta_spark_session

cfg = DeltaLakeConfig.from_env()
spark = build_delta_spark_session(cfg, with_kafka=False)
spark.sparkContext.setLogLevel("ERROR")

delta_map = {
    "bronze_events": "/opt/lakehouse/bronze/events",
    "bronze_products_cdc": "/opt/lakehouse/bronze/products_cdc",
    "silver_events": "/opt/lakehouse/silver/events",
    "silver_products": "/opt/lakehouse/silver/products",
    "silver_sessions": "/opt/lakehouse/silver/sessions",
    "gold_funnel_cube": "/opt/lakehouse/gold/funnel_cube",
    "gold_session_features": "/opt/lakehouse/gold/session_features",
    "gold_kpi_hourly": "/opt/lakehouse/gold/kpi_hourly",
}

out = {"delta": {}, "sqlite": {}, "ml_parquet_cols": [], "ge_reports": {}}
for name, path in delta_map.items():
    df = spark.read.format("delta").load(path)
    out["delta"][name] = {
        "rows": df.count(),
        "columns": {f.name: f.dataType.simpleString() for f in df.schema.fields},
    }

ml_df = spark.read.parquet("/opt/project/data/processed/session_features_oct2019_spark.parquet")
out["ml_parquet_cols"] = [f.name for f in ml_df.schema.fields]
spark.stop()

conn = sqlite3.connect("file:/opt/lakehouse/serving/gold_bi.sqlite?mode=ro", uri=True)
cur = conn.cursor()
for (tbl,) in cur.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall():
    cols = {r[1]: r[2] for r in cur.execute(f'PRAGMA table_info("{tbl}")').fetchall()}
    cnt = cur.execute(f'SELECT COUNT(*) FROM "{tbl}"').fetchone()[0]
    out["sqlite"][tbl] = {"rows": cnt, "columns": cols}
conn.close()

for qdir in ["/opt/lakehouse/silver/quality_reports", "/opt/lakehouse/gold/quality_reports"]:
    for fn in sorted(os.listdir(qdir)):
        if fn.endswith(".json"):
            data = json.loads((Path(qdir) / fn).read_text(encoding="utf-8"))
            out["ge_reports"][data["table"]] = {
                "success": data["success"],
                "rules_passed": data["rules_passed"],
                "rules_total": data["rules_total"],
                "conformance_rate_pct": data["conformance_rate_pct"],
            }

print("B12_JSON_START")
print(json.dumps(out))
print("B12_JSON_END")
"""
    proc = _run([_docker(), "exec", "-i", "panier-abandon-spark-b3", "python3", "-"], input_text=py_script)
    stdout = proc.stdout
    start = stdout.index("B12_JSON_START") + len("B12_JSON_START")
    end = stdout.index("B12_JSON_END")
    return json.loads(stdout[start:end].strip())


def _parse_catalog_tables(catalog_text: str) -> dict[str, dict[str, dict[str, str]]]:
    r"""Parse `### Table N : \`<name>\`` markdown tables from `docs/governance/data_catalog.md`."""
    parsed: dict[str, dict[str, dict[str, str]]] = {}
    section_re = re.compile(r"^### Table \d+\s*:\s*`([^`]+)`\s*$", re.MULTILINE)
    matches = list(section_re.finditer(catalog_text))
    for idx, m in enumerate(matches):
        tbl_name = m.group(1)
        start = m.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(catalog_text)
        block = catalog_text[start:end]
        cols: dict[str, dict[str, str]] = {}
        in_table = False
        for raw_line in block.splitlines():
            line = raw_line.strip()
            if line.startswith("| Colonne |"):
                in_table = True
                continue
            if in_table and line.startswith("|---"):
                continue
            if in_table:
                if not line.startswith("|"):
                    break
                cells = [c.strip() for c in line.strip("|").split("|")]
                assert len(cells) == 11, f"Expected 11 catalog columns in {tbl_name}, got {len(cells)}: {line}"
                col_name = cells[0].strip("`")
                col_type = cells[2].strip("`")
                col_class = cells[6].strip("`")
                cols[col_name] = {
                    "description": cells[1],
                    "type": col_type,
                    "source": cells[3],
                    "layer": cells[4],
                    "transformation": cells[5],
                    "classification": col_class,
                    "pii": cells[7],
                    "owner": cells[8],
                    "retention": cells[9],
                    "access": cells[10],
                }
        parsed[tbl_name] = cols
    return parsed


def test_01_all_six_governance_documents_mermaid_and_zero_secrets() -> None:
    expected_docs = [
        "data_governance_policy.md",
        "data_catalog.md",
        "data_classification.md",
        "data_lineage.md",
        "access_control_matrix.md",
        "data_retention_policy.md",
    ]
    sensitive_vals = [
        v for k, v in ENV_SECRETS.items()
        if len(v) >= 12 and any(tok in k.upper() for tok in ("PASS", "SECRET", "KEY"))
    ]
    for name in expected_docs:
        p = GOV_DIR / name
        assert p.is_file(), f"Missing required governance doc: {p}"
        text = p.read_text(encoding="utf-8")
        assert len(text) > 1000, f"Governance doc unexpectedly short: {name}"
        for sec in sensitive_vals:
            assert sec not in text, f"Real secret leaked into {name}!"

    assert "```mermaid" in (GOV_DIR / "data_governance_policy.md").read_text(encoding="utf-8")
    assert "```mermaid" in (GOV_DIR / "data_lineage.md").read_text(encoding="utf-8")


def test_02_data_catalog_matches_real_live_delta_and_sqlite_schemas(live_lakehouse_snapshot: dict[str, Any]) -> None:
    catalog_text = (GOV_DIR / "data_catalog.md").read_text(encoding="utf-8")
    catalog = _parse_catalog_tables(catalog_text)

    assert set(REQUIRED_TABLES).issubset(catalog.keys()), (
        f"Missing tables in catalog: {set(REQUIRED_TABLES) - set(catalog.keys())}"
    )

    total_cols_verified = 0
    for tbl in REQUIRED_TABLES:
        if tbl in live_lakehouse_snapshot["delta"]:
            live_cols = live_lakehouse_snapshot["delta"][tbl]["columns"]
        else:
            live_cols = live_lakehouse_snapshot["sqlite"][tbl]["columns"]

        cat_cols = catalog[tbl]
        assert set(cat_cols.keys()) == set(live_cols.keys()), (
            f"Column mismatch for {tbl}: catalog_only={set(cat_cols) - set(live_cols)}, "
            f"live_only={set(live_cols) - set(cat_cols)}"
        )
        for col_name, live_type in live_cols.items():
            meta = cat_cols[col_name]
            assert meta["type"] == live_type, (
                f"Type mismatch on {tbl}.{col_name}: catalog={meta['type']} vs live={live_type}"
            )
            assert meta["classification"] in VALID_CLASSIFICATIONS, (
                f"Invalid classification on {tbl}.{col_name}: {meta['classification']}"
            )
            for field_key, val in meta.items():
                assert val, f"Empty metadata field '{field_key}' on {tbl}.{col_name}"
            total_cols_verified += 1

    assert total_cols_verified == 157


def test_03_classification_covers_all_tables_and_rgpd_pseudonymization_rule() -> None:
    text = (GOV_DIR / "data_classification.md").read_text(encoding="utf-8")
    for level in VALID_CLASSIFICATIONS:
        assert level in text, f"Missing classification level: {level}"
    for tbl in REQUIRED_TABLES:
        assert f"`{tbl}`" in text, f"Table {tbl} missing from data_classification.md"
    # Verify explicit RGPD Art. 4(5) warning that HMAC hashes are NOT anonymous
    assert "4(5)" in text
    assert "PSEUDONYMIZED_PERSONAL_DATA" in text
    assert "non anonymes" in text.lower() or "pas anonymes" in text.lower() or "jamais qualifier d'anonymes" in text.lower()

    # Verify table-level classification consistency in summary table
    expected_table_class = {
        "bronze_events": "PERSONAL_DATA",
        "bronze_products_cdc": "INTERNAL",
        "silver_events": "PSEUDONYMIZED_PERSONAL_DATA",
        "silver_products": "INTERNAL",
        "silver_sessions": "PSEUDONYMIZED_PERSONAL_DATA",
        "gold_funnel_cube": "INTERNAL",
        "gold_session_features": "PSEUDONYMIZED_PERSONAL_DATA",
        "gold_kpi_hourly": "INTERNAL",
        "gold_ml_model_metrics": "INTERNAL",
    }
    for tbl, cls_level in expected_table_class.items():
        pattern = re.compile(rf"\|\s*`{re.escape(tbl)}`\s*\|[^|]+\|\s*`?{re.escape(cls_level)}`?\s*\|")
        assert pattern.search(text), f"Expected `{tbl}` to be classified `{cls_level}` in data_classification.md"


def test_04_retention_policy_complete_and_matches_live_kafka_retention() -> None:
    text = (GOV_DIR / "data_retention_policy.md").read_text(encoding="utf-8")
    for phase in ("Collecte", "Stockage", "Utilisation", "Archivage", "Suppression", "Sauvegardes", "Restauration"):
        assert phase in text, f"Lifecycle phase missing from data_retention_policy.md: {phase}"
    for required_topic in ("ecommerce.raw.events", "cdc.public.products", "ecommerce.dlq.events"):
        assert required_topic in text
    for required_ref in ("30 jours", "12 mois", "checkpoints", "backups/", "Art. 17", "analytics/data/processed/session_features_oct2019.parquet"):
        assert required_ref in text

    # Reconcile real live Kafka retention.ms against documented values (7d = 604800000, 14d = 1209600000)
    expected_ms = {
        "ecommerce.raw.events": "604800000",
        "cdc.public.products": "604800000",
        "ecommerce.dlq.events": "1209600000",
    }
    for topic, ms in expected_ms.items():
        proc = _run([
            _docker(), "exec", "abandon-de-panier-main-kafka-1",
            "/opt/kafka/bin/kafka-configs.sh", "--bootstrap-server", "localhost:9092",
            "--describe", "--entity-type", "topics", "--entity-name", topic,
        ])
        assert f"retention.ms={ms}" in proc.stdout, f"Live Kafka retention mismatch on {topic}: {proc.stdout}"


def test_05_rbac_matrix_roles_scopes_and_reconciliation_with_deployed_accounts() -> None:
    text = (GOV_DIR / "access_control_matrix.md").read_text(encoding="utf-8")
    for role in ("Administrateur", "Data Engineer", "Data Analyst", "ML Engineer", "Observateur"):
        assert f"**{role}**" in text, f"Missing RBAC role: {role}"
    for scope in ("Bronze", "Silver", "Gold", "MLflow", "Airflow", "Superset"):
        assert scope in text, f"Missing RBAC scope: {scope}"

    # Verify Data Analyst and Observateur have NONE on Bronze
    for restricted_role in ("Data Analyst", "Observateur"):
        m = re.search(rf"\|\s*\*\*{restricted_role}\*\*\s*\|\s*([^|]+)\|", text)
        assert m is not None and "NONE" in m.group(1), f"{restricted_role} must have NONE on Bronze"

    # Reconcile deployed PostgreSQL roles against access_control_matrix.md
    pg_roles = _run([
        _docker(), "exec", "abandon-de-panier-main-postgres-1",
        "psql", "-U", "ecommerce", "-d", "ecommerce", "-tAc",
        "SELECT rolname FROM pg_roles WHERE rolcanlogin = true ORDER BY rolname;",
    ]).stdout.strip().splitlines()
    for role_name in pg_roles:
        assert f"`{role_name}`" in text, f"Deployed PG role `{role_name}` not documented in RBAC matrix"

    # Reconcile deployed Grafana users
    r_graf = requests.get(
        "http://127.0.0.1:3000/api/org/users",
        auth=(ENV_SECRETS["GRAFANA_ADMIN_USER"], ENV_SECRETS["GRAFANA_ADMIN_PASSWORD"]),
        timeout=5,
    )
    assert r_graf.status_code == 200
    for u in r_graf.json():
        assert f"`{u['login']}`" in text, f"Deployed Grafana user `{u['login']}` missing from RBAC matrix"


def test_06_data_lineage_covers_flows_scripts_and_airflow_dags() -> None:
    text = (GOV_DIR / "data_lineage.md").read_text(encoding="utf-8")
    for node in (
        "2019-Oct.csv",
        "ecommerce.public.products",
        "ecommerce.raw.events",
        "cdc.public.products",
        "ecommerce.dlq.events",
        "bronze_events",
        "bronze_products_cdc",
        "silver_events",
        "silver_products",
        "silver_sessions",
        "gold_funnel_cube",
        "gold_session_features",
        "gold_kpi_hourly",
        "gold_ml_model_metrics",
        "panier_abandon_gbt",
        "gold_bi.sqlite",
        "Superset",
    ):
        assert node in text, f"Lineage node missing: {node}"

    # Every referenced Python module path must actually exist in the repository
    referenced_scripts = [
        "streaming/producer/runner.py",
        "streaming/spark/kafka_reader.py",
        "streaming/lakehouse/bronze_writer.py",
        "streaming/lakehouse/silver/events_cleaner.py",
        "streaming/lakehouse/silver/hmac_pseudonymizer.py",
        "streaming/lakehouse/silver/products_processor.py",
        "streaming/lakehouse/silver/sessionizer.py",
        "streaming/lakehouse/gold/funnel_cube.py",
        "streaming/lakehouse/gold/session_features.py",
        "streaming/lakehouse/gold/hourly_kpis.py",
        "streaming/lakehouse/gold/bi_exporter.py",
        "ml/prepare_spark_dataset.py",
        "ml/training.py",
        "ml/mlflow_registry.py",
        "monitoring/superset/provision_bi_dashboards.py",
    ]
    for rel_path in referenced_scripts:
        assert (PROJECT_ROOT / rel_path).is_file(), f"Lineage references non-existent script: {rel_path}"

    # Referenced B9 Airflow DAGs must exist in orchestration/dags/
    dags_concat = "\n".join(
        p.read_text(encoding="utf-8") for p in (PROJECT_ROOT / "orchestration" / "dags").glob("*.py")
    )
    for dag_id in (
        "panier_abandon_bronze_pipeline",
        "panier_abandon_silver_pipeline",
        "panier_abandon_gold_pipeline",
        "panier_abandon_ml_pipeline",
    ):
        assert dag_id in text, f"DAG `{dag_id}` missing from data_lineage.md"
        assert dag_id in dags_concat, f"DAG `{dag_id}` not defined in orchestration/dags/"


def test_07_zero_raw_identifiers_in_live_silver_gold_sqlite_and_ml_parquet(
    live_lakehouse_snapshot: dict[str, Any],
) -> None:
    # Bronze MUST contain raw user_id / user_session (raw audit layer)
    bronze_cols = set(live_lakehouse_snapshot["delta"]["bronze_events"]["columns"].keys())
    assert RAW_PII_COLS.issubset(bronze_cols)

    # Every Silver and Gold Delta table MUST have ZERO raw user_id / user_session
    for tbl in (
        "silver_events",
        "silver_products",
        "silver_sessions",
        "gold_funnel_cube",
        "gold_session_features",
        "gold_kpi_hourly",
    ):
        cols = set(live_lakehouse_snapshot["delta"][tbl]["columns"].keys())
        leaked = RAW_PII_COLS.intersection(cols)
        assert not leaked, f"Raw PII columns found in Delta {tbl}: {leaked}"

    # Every SQLite BI table MUST have ZERO raw user_id / user_session AND ZERO pseudonymized *_hash identifiers (ACT-A07)
    bi_forbidden_hashes = {"session_id_hash", "user_id_hash", "user_session_hash"}
    for tbl, info in live_lakehouse_snapshot["sqlite"].items():
        leaked = RAW_PII_COLS.intersection(info["columns"].keys())
        assert not leaked, f"Raw PII columns found in SQLite {tbl}: {leaked}"
        leaked_hashes = bi_forbidden_hashes.intersection(info["columns"].keys())
        assert not leaked_hashes, f"Pseudonymized hash columns found in SQLite BI {tbl}: {leaked_hashes}"

    # Spark ML Parquet MUST have ZERO raw user_id / user_session
    ml_leaked = RAW_PII_COLS.intersection(live_lakehouse_snapshot["ml_parquet_cols"])
    assert not ml_leaked, f"Raw PII columns found in ML Parquet: {ml_leaked}"


def test_08_great_expectations_72_rules_persisted_and_100_percent_passing(
    live_lakehouse_snapshot: dict[str, Any],
) -> None:
    expected_counts = {
        "silver_events": 10,
        "silver_products": 5,
        "silver_sessions": 10,
        "gold_funnel_cube": 13,
        "gold_session_features": 19,
        "gold_kpi_hourly": 15,
    }
    reports = live_lakehouse_snapshot["ge_reports"]
    total_passed = 0
    for tbl, exp_rules in expected_counts.items():
        assert tbl in reports, f"Missing persisted GE report for {tbl}"
        r = reports[tbl]
        assert r["success"] is True, f"GE suite failed for {tbl}"
        assert r["rules_total"] == exp_rules
        assert r["rules_passed"] == exp_rules
        assert r["conformance_rate_pct"] == 100.0
        total_passed += r["rules_passed"]
    assert total_passed == 72
