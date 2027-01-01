"""Controlled Spark CLI execution via Docker SDK & structured reporting (Ticket B9).

Executes existing B3-B8 CLI modules directly inside the independent Spark container
(`panier-abandon-spark-b3`) without rebuilding the Spark image or introducing Spark
dependencies into Airflow. Enforces timeouts, extracts structured JSON outputs, and
writes sanitized JSON execution reports (zero PII, zero secrets).
"""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from orchestration.utils.config import sanitize_payload

logger = logging.getLogger("panier_abandon.orchestration.spark_exec")


class SparkExecutionError(RuntimeError):
    """Raised when a command inside the Spark container fails or returns invalid output."""


def extract_json_from_output(stdout_text: str) -> Any:
    """Extract the final JSON object or array from stdout (tolerant of leading Spark logs)."""
    stripped = stdout_text.strip()
    if not stripped:
        raise SparkExecutionError("Spark command produced empty stdout; expected JSON payload.")

    # Fast path: entire stdout is valid JSON
    try:
        return json.loads(stripped)
    except json.JSONDecodeError:
        pass

    # Fallback: locate the last top-level JSON object/array starting at a line boundary
    decoder = json.JSONDecoder()
    candidates = [m.start() for m in re.finditer(r"(?m)^[\{\[]", stripped)]
    for pos in reversed(candidates):
        try:
            obj, _ = decoder.raw_decode(stripped[pos:])
            return obj
        except json.JSONDecodeError:
            continue

    raise SparkExecutionError(
        f"Failed to parse JSON from Spark stdout tail: {stripped[-400:]}"
    )


def run_spark_cli(
    container_name: str,
    argv: Sequence[str],
    workdir: str = "/opt/project",
    timeout_seconds: int = 300,
    expect_json: bool = True,
) -> dict[str, Any]:
    """Run a CLI command inside `panier-abandon-spark-b3` with timeout and JSON parsing."""
    try:
        import docker
    except ImportError as exc:
        raise SparkExecutionError(f"docker SDK not installed: {exc}") from exc

    started_at = datetime.now(timezone.utc)
    try:
        client = docker.from_env()
        container = client.containers.get(container_name)
    except Exception as exc:
        raise SparkExecutionError(
            f"Cannot connect to Spark container '{container_name}': {exc}"
        ) from exc

    if container.status != "running":
        raise SparkExecutionError(
            f"Spark container '{container_name}' is '{container.status}', expected 'running'."
        )

    wrapped_cmd = ["timeout", "-k", "10", str(int(timeout_seconds)), *list(argv)]
    logger.info("Executing in %s: %s", container_name, " ".join(argv))
    exec_res = container.exec_run(cmd=wrapped_cmd, workdir=workdir, demux=True)
    duration = round((datetime.now(timezone.utc) - started_at).total_seconds(), 3)

    stdout_b, stderr_b = (
        exec_res.output if isinstance(exec_res.output, tuple) else (exec_res.output, b"")
    )
    stdout_text = (stdout_b or b"").decode("utf-8", errors="replace")
    stderr_text = (stderr_b or b"").decode("utf-8", errors="replace")

    if exec_res.exit_code != 0:
        err_tail = (stderr_text or stdout_text)[-800:]
        raise SparkExecutionError(
            f"Command `{' '.join(argv)}` failed in '{container_name}' "
            f"(exit_code={exec_res.exit_code}, duration={duration}s): {err_tail}"
        )

    parsed = extract_json_from_output(stdout_text) if expect_json else stdout_text.strip()
    return {
        "exit_code": int(exec_res.exit_code),
        "duration_seconds": duration,
        "command": list(argv),
        "payload": parsed,
    }


def write_execution_report(
    reports_dir: str | Path,
    dag_id: str,
    run_id: str,
    layer: str,
    status: str,
    summary: dict[str, Any],
    duration_seconds: float | None = None,
    errors: list[str] | None = None,
) -> dict[str, Any]:
    """Persist a sanitized, structured JSON execution report and return compact XCom metadata."""
    out_dir = Path(reports_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    safe_run = re.sub(r"[^a-zA-Z0-9_.-]+", "_", str(run_id))[:80]
    report_data = sanitize_payload(
        {
            "dag_id": dag_id,
            "run_id": run_id,
            "layer": layer,
            "executed_at_utc": datetime.now(timezone.utc).isoformat(),
            "duration_seconds": duration_seconds,
            "status": status,
            "summary": summary,
            "errors": errors or [],
        }
    )

    run_file = out_dir / f"{dag_id}__{safe_run}.json"
    latest_file = out_dir / f"{dag_id}__latest.json"
    serialized = json.dumps(report_data, indent=2, default=str)
    run_file.write_text(serialized, encoding="utf-8")
    latest_file.write_text(serialized, encoding="utf-8")

    compact = {
        "dag_id": dag_id,
        "run_id": run_id,
        "layer": layer,
        "status": status,
        "executed_at_utc": report_data["executed_at_utc"],
        "report_path": str(run_file),
    }
    logger.info("Execution report written: %s", json.dumps(compact))
    return compact
