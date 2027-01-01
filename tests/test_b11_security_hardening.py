"""Automated live security verification suite for Ticket B11 (Lots P0, P1, P2).

Tests every hardened control without printing or exposing any real secret values,
and without mutating Kafka, PostgreSQL business data, Delta Lake, or Spark checkpoints.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
from pathlib import Path

import pytest
import requests
from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parents[1]
ENV_SECRETS = {k: v for k, v in dotenv_values(PROJECT_ROOT / ".env").items() if v is not None}


def _secret(key: str) -> str:
    return ENV_SECRETS.get(key) or os.environ[key]


def _docker() -> str:
    for candidate in (
        shutil.which("docker"),
        r"C:\Users\LAPTOP\AppData\Local\Programs\DockerDesktop\resources\bin\docker.exe",
    ):
        if candidate and Path(candidate).is_file():
            return candidate
    pytest.skip("docker CLI not found")
    return "docker"


def _run(cmd: list[str], env: dict[str, str] | None = None, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, env=env, check=check)


def _port_open(host: str, port: int, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


# ---------------------------------------------------------------------------
# LOT P0 — Critical credential hygiene, port closure, secret & file isolation
# ---------------------------------------------------------------------------


def test_p0_default_credentials_rejected_grafana_and_superset() -> None:
    r_graf = requests.get("http://127.0.0.1:3000/api/org", auth=("admin", "admin"), timeout=5)
    assert r_graf.status_code == 401, f"Grafana accepted default admin/admin: {r_graf.status_code}"

    r_sup = requests.post(
        "http://127.0.0.1:8088/api/v1/security/login",
        json={"username": "admin", "password": "admin", "provider": "db"},
        timeout=10,
    )
    assert r_sup.status_code == 401, f"Superset accepted default admin/admin: {r_sup.status_code}"


def test_p0_viewer_least_privilege_grafana_and_superset() -> None:
    g_user = _secret("GRAFANA_VIEWER_USER")
    g_pass = _secret("GRAFANA_VIEWER_PASSWORD")
    r_search = requests.get("http://127.0.0.1:3000/api/search", auth=(g_user, g_pass), timeout=5)
    assert r_search.status_code == 200
    r_admin = requests.get("http://127.0.0.1:3000/api/admin/stats", auth=(g_user, g_pass), timeout=5)
    assert r_admin.status_code == 403

    s_user = _secret("SUPERSET_VIEWER_USER")
    s_pass = _secret("SUPERSET_VIEWER_PASSWORD")
    r_login = requests.post(
        "http://127.0.0.1:8088/api/v1/security/login",
        json={"username": s_user, "password": s_pass, "provider": "db"},
        timeout=10,
    )
    assert r_login.status_code == 200
    token = r_login.json()["access_token"]
    headers = {"Authorization": f"Bearer {token}"}
    r_dash = requests.get("http://127.0.0.1:8088/api/v1/dashboard/", headers=headers, timeout=10)
    assert r_dash.status_code == 200
    # Viewer must NOT have access to Superset security roles endpoint (admin-only)
    r_sec = requests.get("http://127.0.0.1:8088/api/v1/security/roles/", headers=headers, timeout=10)
    assert r_sec.status_code in (401, 403)


def test_p0_exporters_not_exposed_on_host() -> None:
    assert not _port_open("127.0.0.1", 9187), "postgres-exporter port 9187 should not be exposed on host"
    assert not _port_open("127.0.0.1", 9308), "kafka-exporter port 9308 should not be exposed on host"


def test_p0_superset_no_dotenv_no_secret_leak_and_readonly_sqlite() -> None:
    code = (
        "import os, sqlite3, json\n"
        "res = {\n"
        "  'dotenv_exists': os.path.exists('/opt/project/.env'),\n"
        "  'bronze_exists': os.path.exists('/opt/lakehouse/bronze'),\n"
        "  'silver_exists': os.path.exists('/opt/lakehouse/silver'),\n"
        "  'gold_delta_exists': os.path.exists('/opt/lakehouse/gold'),\n"
        "  'has_pg_pw': 'POSTGRES_PASSWORD' in os.environ,\n"
        "  'has_hmac': 'HMAC_SECRET_KEY' in os.environ or 'PSEUDONYMIZATION_HMAC_SECRET' in os.environ,\n"
        "}\n"
        "conn = sqlite3.connect('/opt/lakehouse/serving/gold_bi.sqlite')\n"
        "sess_cols = [r[1] for r in conn.execute('PRAGMA table_info(\"gold_session_features\")').fetchall()]\n"
        "res['sqlite_hash_cols'] = [c for c in sess_cols if c in ('session_id_hash','user_id_hash','user_session_hash')]\n"
        "try:\n"
        "  conn.execute('CREATE TABLE b11_ro_test (x INT)')\n"
        "  res['write_blocked'] = False\n"
        "except sqlite3.OperationalError:\n"
        "  res['write_blocked'] = True\n"
        "print(json.dumps(res))\n"
    )
    proc = _run([_docker(), "exec", "panier-abandon-superset", "python3", "-c", code])
    data = json.loads(proc.stdout.strip())
    assert data["dotenv_exists"] is False
    assert data["bronze_exists"] is False, "Superset must NOT have access to /opt/lakehouse/bronze!"
    assert data["silver_exists"] is False, "Superset must NOT have access to /opt/lakehouse/silver!"
    assert data["gold_delta_exists"] is False, "Superset must NOT have access to /opt/lakehouse/gold!"
    assert data["sqlite_hash_cols"] == [], f"Pseudonymized hash columns leaked to SQLite BI: {data['sqlite_hash_cols']}"
    assert data["has_pg_pw"] is False
    assert data["has_hmac"] is False
    assert data["write_blocked"] is True


def test_p0_compose_files_hardened_no_latest_no_default_admin() -> None:
    compose_files = [
        PROJECT_ROOT / "docker-compose.monitoring.yml",
        PROJECT_ROOT / "docker-compose.airflow.yml",
        PROJECT_ROOT / "docker-compose.mlflow.yml",
        PROJECT_ROOT / "docker-compose.spark.yml",
    ]
    for path in compose_files:
        raw_lines = path.read_text(encoding="utf-8").splitlines()
        active_text = "\n".join(ln for ln in raw_lines if not ln.lstrip().startswith("#"))
        assert ":latest" not in active_text, f"Floating :latest tag found in {path.name}"
        assert ":-admin}" not in active_text.replace("GRAFANA_ADMIN_USER:-admin}", ""), (
            f"Hardcoded :-admin password fallback found in {path.name}"
        )
        assert "no-new-privileges:true" in active_text, f"Missing no-new-privileges in {path.name}"


def test_p0_airflow_password_file_permissions_600() -> None:
    proc = _run([
        _docker(), "exec", "panier-abandon-airflow",
        "stat", "-c", "%a", "/opt/airflow/simple_auth_manager_passwords.json.generated",
    ])
    assert proc.stdout.strip() == "600"


# ---------------------------------------------------------------------------
# LOT P1 — Least-privilege DB roles, Debezium migration, MLflow auth, Isolation
# ---------------------------------------------------------------------------


def test_p1_postgresql_least_privilege_roles_and_negative_denials() -> None:
    sql_roles = (
        "SELECT rolname, rolsuper FROM pg_roles "
        "WHERE rolname IN ('airflow_svc','mlflow_svc','debezium_cdc','monitor_ro') ORDER BY rolname;"
    )
    proc = _run([
        _docker(), "exec", "abandon-de-panier-main-postgres-1",
        "psql", "-U", "ecommerce", "-d", "ecommerce", "-tAc", sql_roles,
    ])
    rows = [line.split("|") for line in proc.stdout.strip().splitlines() if line]
    role_map = {name: (is_sup == "t") for name, is_sup in rows}
    assert role_map == {
        "airflow_svc": False,
        "debezium_cdc": False,
        "mlflow_svc": False,
        "monitor_ro": False,
    }

    # Negative cross-DB and table privilege tests via TCP 127.0.0.1 (scram-sha-256)
    def pg_exec(user: str, pw_env: str, db: str, sql: str) -> subprocess.CompletedProcess[str]:
        return _run(
            [
                _docker(), "exec", "-e", f"PGPASSWORD={_secret(pw_env)}",
                "abandon-de-panier-main-postgres-1",
                "psql", "-h", "127.0.0.1", "-U", user, "-d", db, "-tAc", sql,
            ],
            check=False,
        )

    assert pg_exec("mlflow_svc", "PG_MLFLOW_PASSWORD", "ecommerce", "SELECT 1;").returncode != 0
    assert pg_exec("airflow_svc", "PG_AIRFLOW_PASSWORD", "mlflow", "SELECT 1;").returncode != 0
    assert pg_exec("monitor_ro", "PG_MONITOR_PASSWORD", "ecommerce", "SELECT count(*) FROM public.products;").returncode != 0
    assert pg_exec("debezium_cdc", "PG_DEBEZIUM_PASSWORD", "ecommerce", "SELECT count(*) FROM public.products;").returncode == 0
    assert pg_exec(
        "debezium_cdc", "PG_DEBEZIUM_PASSWORD", "ecommerce",
        "INSERT INTO public.products (product_id, category_id, brand, price) VALUES (-999999, 1, 'test', 1.0);",
    ).returncode != 0


def test_p1_debezium_connector_uses_debezium_cdc_and_running() -> None:
    cfg = requests.get("http://127.0.0.1:18083/connectors/postgres-products-cdc/config", timeout=5).json()
    assert cfg.get("database.user") == "debezium_cdc"
    assert cfg.get("publication.autocreate.mode") == "disabled"
    assert cfg.get("database.sslmode") == "require"

    status = requests.get("http://127.0.0.1:18083/connectors/postgres-products-cdc/status", timeout=5).json()
    assert status["connector"]["state"] == "RUNNING"
    assert status["tasks"][0]["state"] == "RUNNING"

    # Also verify PostgreSQL logical replication slot is ACTUALLY active (closes silent retry-loop blind spot)
    slot_active = _run([
        _docker(), "exec", "abandon-de-panier-main-postgres-1",
        "psql", "-U", "ecommerce", "-d", "ecommerce", "-tAc",
        "SELECT active FROM pg_replication_slots WHERE slot_name = 'debezium_products_slot';",
    ]).stdout.strip()
    assert slot_active == "t", f"Debezium replication slot is NOT active in PostgreSQL: {slot_active!r}"


def test_p1_mlflow_non_root_and_basic_auth_enforced() -> None:
    uid = _run([_docker(), "exec", "panier-abandon-mlflow", "id", "-u"]).stdout.strip()
    assert uid == "1001"

    url = "http://127.0.0.1:5000/api/2.0/mlflow/registered-models/search"
    r_unauth = requests.get(url, timeout=5)
    assert r_unauth.status_code == 401

    r_admin = requests.get(
        url,
        auth=(_secret("MLFLOW_TRACKING_USERNAME"), _secret("MLFLOW_TRACKING_PASSWORD")),
        timeout=5,
    )
    assert r_admin.status_code == 200
    names = [m["name"] for m in r_admin.json().get("registered_models", [])]
    assert "panier_abandon_gbt" in names

    r_viewer = requests.get(
        url,
        auth=(_secret("MLFLOW_VIEWER_USERNAME"), _secret("MLFLOW_VIEWER_PASSWORD")),
        timeout=5,
    )
    assert r_viewer.status_code == 200


def test_p1_superset_network_isolation_and_talisman_csp() -> None:
    for cname in ("panier-abandon-superset", "panier-abandon-grafana"):
        nets_raw = _run([_docker(), "inspect", "--format", "{{json .NetworkSettings.Networks}}", cname]).stdout.strip()
        nets = list(json.loads(nets_raw).keys())
        assert all("observability_bi" in n for n in nets), f"{cname} attached to unexpected networks: {nets}"
        assert not any("platform" in n for n in nets), f"{cname} must NOT be on platform network"

    probe_code = (
        "import socket, json; "
        "targets = [('kafka',9092),('postgres',5432),('connect',8083),('mlflow',5000)]; "
        "res = {};\n"
        "for h,p in targets:\n"
        "  try:\n"
        "    socket.create_connection((h,p), timeout=1.5).close()\n"
        "    res[h] = 'REACHABLE'\n"
        "  except OSError:\n"
        "    res[h] = 'ISOLATED'\n"
        "print(json.dumps(res))"
    )
    probe_out = json.loads(_run([_docker(), "exec", "panier-abandon-superset", "python3", "-c", probe_code]).stdout.strip())
    assert all(v == "ISOLATED" for v in probe_out.values()), f"Superset reached internal service: {probe_out}"

    r_login = requests.get("http://127.0.0.1:8088/login/", timeout=10)
    assert r_login.status_code == 200
    assert "Content-Security-Policy" in r_login.headers
    assert r_login.headers.get("X-Frame-Options") == "SAMEORIGIN"


def test_p1_hmac_secret_unified_without_leaking_secret() -> None:
    k1 = ENV_SECRETS.get("HMAC_SECRET_KEY", "")
    k2 = ENV_SECRETS.get("PSEUDONYMIZATION_HMAC_SECRET", "")
    assert len(k1) >= 32
    assert k1 == k2
    assert "CHANGE_ME" not in k1 and "replace-with" not in k1


# ---------------------------------------------------------------------------
# LOT P2 — Docker Socket Proxy, Prometheus Auth, Postgres TLS, Encrypted Backup
# ---------------------------------------------------------------------------


def test_p2_airflow_no_docker_sock_and_proxy_enforces_allowlist() -> None:
    mounts_json = _run([_docker(), "inspect", "--format", "{{json .Mounts}}", "panier-abandon-airflow"]).stdout.strip()
    mounts = json.loads(mounts_json)
    assert not any("docker.sock" in (m.get("Destination", "") + m.get("Source", "")) for m in mounts), (
        "Airflow must NOT mount /var/run/docker.sock directly"
    )

    proxy_ro = _run([_docker(), "inspect", "--format", "{{.HostConfig.ReadonlyRootfs}}|{{.Config.User}}", "panier-abandon-spark-proxy"]).stdout.strip()
    assert proxy_ro == "true|1001:0"

    test_code = (
        "import json, docker, urllib.request, urllib.error\n"
        "client = docker.from_env()\n"
        "res = {}\n"
        "c = client.containers.get('panier-abandon-spark-b3')\n"
        "rc, out = c.exec_run(['echo', 'PROXY_ALLOW_OK'])\n"
        "res['spark_allow_ok'] = (rc == 0 and b'PROXY_ALLOW_OK' in out)\n"
        "for label, fn in [\n"
        "  ('deny_postgres', lambda: client.containers.get('abandon-de-panier-main-postgres-1')),\n"
        "  ('deny_list_all', lambda: client.containers.list()),\n"
        "]:\n"
        "  try:\n"
        "    fn()\n"
        "    res[label] = 'UNEXPECTED_ALLOW'\n"
        "  except docker.errors.APIError as e:\n"
        "    res[label] = e.response.status_code if e.response is not None else -1\n"
        "try:\n"
        "  req = urllib.request.Request('http://spark-docker-proxy:2375/containers/create', data=b'{}', method='POST')\n"
        "  urllib.request.urlopen(req, timeout=5)\n"
        "  res['deny_create'] = 200\n"
        "except urllib.error.HTTPError as e:\n"
        "  res['deny_create'] = e.code\n"
        "print(json.dumps(res))\n"
    )
    out = json.loads(_run([_docker(), "exec", "panier-abandon-airflow", "python3", "-c", test_code]).stdout.strip())
    assert out["spark_allow_ok"] is True
    assert out["deny_postgres"] == 403
    assert out["deny_list_all"] == 403
    assert out["deny_create"] == 403


def test_p2_docker_exec_proxy_blocks_detach_privileged_and_smuggling() -> None:
    """Verify ACT-A03 hardening: Privileged=true, Detach=true, missing Upgrade:tcp, and pipelining are blocked (403)."""
    # 1. Pure local unit checks on proxy validation helpers
    from security import docker_exec_proxy as proxy

    assert proxy.validate_exec_create_body(b'{"Cmd":["echo","ok"],"Privileged":false}')[0] is True
    assert proxy.validate_exec_create_body(b'{"Cmd":["id"],"Privileged":true}')[0] is False
    assert proxy.validate_exec_create_body(b'{"Cmd":["id"],"privileged":true}')[0] is False
    assert proxy.validate_exec_create_body(b"not-json")[0] is False

    upg_hdrs = {"connection": ["Upgrade"], "upgrade": ["tcp"]}
    assert proxy.validate_exec_start_request(upg_hdrs, b'{"Detach":false,"Tty":false}')[0] is True
    assert proxy.validate_exec_start_request(upg_hdrs, b'{"Detach":true,"Tty":false}')[0] is False
    assert proxy.validate_exec_start_request(upg_hdrs, b'{"detach":true}')[0] is False
    assert proxy.validate_exec_start_request({"connection": ["keep-alive"]}, b'{"Detach":false}')[0] is False
    assert proxy.is_http_101_response(b"HTTP/1.1 101 UPGRADED\r\nUpgrade: tcp") is True
    assert proxy.is_http_101_response(b"HTTP/1.1 200 OK\r\nContent-Length: 0") is False

    # 2. Live negative & positive probes from inside panier-abandon-airflow -> spark-docker-proxy:2375
    live_probe = (
        "import json, socket, docker, urllib.request, urllib.error\n"
        "res = {}\n"
        "def raw_send(raw_bytes):\n"
        "    s = socket.create_connection(('spark-docker-proxy', 2375), timeout=5)\n"
        "    s.settimeout(3.0)\n"
        "    s.sendall(raw_bytes)\n"
        "    chunks = []\n"
        "    try:\n"
        "        while True:\n"
        "            d = s.recv(4096)\n"
        "            if not d: break\n"
        "            chunks.append(d)\n"
        "    except socket.timeout:\n"
        "        pass\n"
        "    finally:\n"
        "        s.close()\n"
        "    return b''.join(chunks)\n"
        "# (a) Privileged=true on allowed container exec create -> 403\n"
        "for label, body in [\n"
        "    ('deny_privileged_upper', b'{\"Cmd\":[\"id\"],\"Privileged\":true}'),\n"
        "    ('deny_privileged_lower', b'{\"Cmd\":[\"id\"],\"privileged\":true}'),\n"
        "]:\n"
        "    try:\n"
        "        req = urllib.request.Request(\n"
        "            'http://spark-docker-proxy:2375/containers/panier-abandon-spark-b3/exec',\n"
        "            data=body, headers={'Content-Type': 'application/json'}, method='POST',\n"
        "        )\n"
        "        urllib.request.urlopen(req, timeout=5)\n"
        "        res[label] = 200\n"
        "    except urllib.error.HTTPError as e:\n"
        "        res[label] = e.code\n"
        "# Create a legitimate non-privileged exec ID to test /exec/<id>/start bypass vectors\n"
        "req_ok = urllib.request.Request(\n"
        "    'http://spark-docker-proxy:2375/containers/panier-abandon-spark-b3/exec',\n"
        "    data=b'{\"AttachStdout\":true,\"AttachStderr\":true,\"Cmd\":[\"echo\",\"NOOP\"]}',\n"
        "    headers={'Content-Type': 'application/json'}, method='POST',\n"
        ")\n"
        "exec_id = json.loads(urllib.request.urlopen(req_ok, timeout=5).read().decode())['Id']\n"
        "# (b) Detached exec/start WITHOUT Upgrade + pipelined forbidden GET /containers/json -> 403 & no leak\n"
        "b_det = b'{\"Detach\":true,\"Tty\":false}'\n"
        "raw_b = (\n"
        "    f'POST /exec/{exec_id}/start HTTP/1.1\\r\\nHost: spark-docker-proxy\\r\\n'\n"
        "    f'Content-Type: application/json\\r\\nContent-Length: {len(b_det)}\\r\\nConnection: keep-alive\\r\\n\\r\\n'\n"
        ").encode() + b_det + b'GET /containers/json HTTP/1.1\\r\\nHost: spark-docker-proxy\\r\\n\\r\\n'\n"
        "resp_b = raw_send(raw_b)\n"
        "res['detach_no_upgrade_403'] = resp_b.startswith(b'HTTP/1.1 403')\n"
        "res['detach_pipeline_no_containers_leak'] = (b'panier-abandon-postgres' not in resp_b and b'HTTP/1.1 200' not in resp_b)\n"
        "# (c) Detached exec/start WITH Upgrade: tcp -> still 403\n"
        "raw_c = (\n"
        "    f'POST /exec/{exec_id}/start HTTP/1.1\\r\\nHost: spark-docker-proxy\\r\\n'\n"
        "    f'Connection: Upgrade\\r\\nUpgrade: tcp\\r\\nContent-Type: application/json\\r\\n'\n"
        "    f'Content-Length: {len(b_det)}\\r\\n\\r\\n'\n"
        ").encode() + b_det\n"
        "res['detach_with_upgrade_403'] = raw_send(raw_c).startswith(b'HTTP/1.1 403')\n"
        "# (d) Attached exec/start WITHOUT Upgrade: tcp -> 403\n"
        "b_att = b'{\"Detach\":false,\"Tty\":false}'\n"
        "raw_d = (\n"
        "    f'POST /exec/{exec_id}/start HTTP/1.1\\r\\nHost: spark-docker-proxy\\r\\n'\n"
        "    f'Content-Type: application/json\\r\\nContent-Length: {len(b_att)}\\r\\n\\r\\n'\n"
        ").encode() + b_att\n"
        "res['attached_no_upgrade_403'] = raw_send(raw_d).startswith(b'HTTP/1.1 403')\n"
        "# (e) Legitimate docker-py demux exec on panier-abandon-spark-b3 still works\n"
        "client = docker.from_env()\n"
        "c = client.containers.get('panier-abandon-spark-b3')\n"
        "rc, (so, se) = c.exec_run(['echo', 'PROXY_ACT_A03_OK'], demux=True)\n"
        "res['legit_demux_ok'] = (rc == 0 and b'PROXY_ACT_A03_OK' in (so or b''))\n"
        "print(json.dumps(res))\n"
    )
    out = json.loads(_run([_docker(), "exec", "panier-abandon-airflow", "python3", "-c", live_probe]).stdout.strip())
    assert out["deny_privileged_upper"] == 403
    assert out["deny_privileged_lower"] == 403
    assert out["detach_no_upgrade_403"] is True
    assert out["detach_pipeline_no_containers_leak"] is True
    assert out["detach_with_upgrade_403"] is True
    assert out["attached_no_upgrade_403"] is True
    assert out["legit_demux_ok"] is True


def test_p2_prometheus_basic_auth_and_grafana_datasource_ok() -> None:
    r_unauth = requests.get("http://127.0.0.1:9090/api/v1/targets", timeout=5)
    assert r_unauth.status_code == 401

    r_auth = requests.get(
        "http://127.0.0.1:9090/api/v1/targets",
        auth=(_secret("PROMETHEUS_ADMIN_USER"), _secret("PROMETHEUS_ADMIN_PASSWORD")),
        timeout=5,
    )
    assert r_auth.status_code == 200
    targets = {t["labels"]["job"]: t["health"] for t in r_auth.json()["data"]["activeTargets"]}
    assert targets == {"kafka": "up", "postgres": "up", "prometheus": "up"}

    r_gds = requests.get(
        "http://127.0.0.1:3000/api/datasources/uid/prometheus-main/health",
        auth=(_secret("GRAFANA_ADMIN_USER"), _secret("GRAFANA_ADMIN_PASSWORD")),
        timeout=5,
    )
    assert r_gds.status_code == 200
    assert r_gds.json().get("status") == "OK"


def test_p2_postgresql_tls_enabled_and_scram_hba() -> None:
    ssl_val = _run([
        _docker(), "exec", "abandon-de-panier-main-postgres-1",
        "psql", "-U", "ecommerce", "-d", "ecommerce", "-tAc", "SHOW ssl;",
    ]).stdout.strip()
    assert ssl_val == "on"

    # Prove TLS connection negotiates successfully with sslmode=require
    tls_conn = _run([
        _docker(), "exec", "-e", f"PGPASSWORD={_secret('PG_DEBEZIUM_PASSWORD')}",
        "abandon-de-panier-main-postgres-1",
        "psql", "host=127.0.0.1 dbname=ecommerce user=debezium_cdc sslmode=require",
        "-c", "SELECT ssl, version FROM pg_stat_ssl WHERE pid = pg_backend_pid();",
    ])
    assert "TLSv1" in tls_conn.stdout

    hba = _run([
        _docker(), "exec", "abandon-de-panier-main-postgres-1",
        "cat", "/var/lib/postgresql/data/pg_hba.conf",
    ]).stdout
    for line in hba.splitlines():
        s = line.strip()
        if s.startswith("host") and ("127.0.0.1/32" in s or "::1/128" in s):
            assert "scram-sha-256" in s and "trust" not in s


def test_p2_encrypted_backup_manifest_and_restore_integrity() -> None:
    from scripts.backup_platform import verify_encrypted_backup

    backup_dir = PROJECT_ROOT / "backups"
    manifests = sorted(backup_dir.glob("panier_abandon_backup_*.manifest.json"))
    assert len(manifests) >= 1, "No encrypted backup manifest found under backups/"
    latest_manifest = json.loads(manifests[-1].read_text(encoding="utf-8"))
    enc_file = backup_dir / latest_manifest["encrypted_file"]
    assert enc_file.is_file()

    check = verify_encrypted_backup(enc_file, expected_plain_sha256=latest_manifest["plaintext_sha256"])
    assert check["decryption_ok"] is True
    assert check["sha256_matched"] is True
    assert check["missing_required_members"] == []
    assert check["restore_valid"] is True
