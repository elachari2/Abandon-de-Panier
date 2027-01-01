"""Idempotent read-only BI serving exporter: Delta Gold -> SQLite (Ticket B10 prep).

Reads the three Delta Lake Gold tables (`gold_funnel_cube`, `gold_session_features`,
`gold_kpi_hourly`) and optional aggregated B7 ML summary metrics strictly read-only,
validates zero raw PII columns, and atomically writes `/opt/lakehouse/serving/gold_bi.sqlite`
on the persistent `lakehouse_delta_data` volume so Apache Superset can query Gold
data with zero extra services and physical `:ro` mount isolation.

Delta Lake remains the sole source of truth; Gold tables are NEVER modified.
"""

from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from streaming.lakehouse.delta_tables import build_delta_spark_session, is_delta_table
from streaming.lakehouse.gold.config import GoldConfig

RAW_PII_COLUMNS = {"user_id", "user_session"}
BI_EXCLUDED_PSEUDONYMIZED_COLUMNS = {
    "session_id_hash",
    "user_id_hash",
    "user_session_hash",
}
DEFAULT_SERVING_DB_REL = Path("serving") / "gold_bi.sqlite"


def _sqlite_type(spark_type_str: str) -> str:
    low = spark_type_str.lower()
    if any(t in low for t in ("int", "long", "short", "byte", "bool")):
        return "INTEGER"
    if any(t in low for t in ("double", "float", "decimal")):
        return "REAL"
    return "TEXT"


def _serialize_cell(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float, str)):
        return value
    return str(value)


def _export_delta_table_to_sqlite(
    spark: SparkSession,
    delta_path: Path,
    table_name: str,
    conn: sqlite3.Connection,
) -> dict[str, Any]:
    if not is_delta_table(delta_path):
        raise FileNotFoundError(f"Delta Gold table missing: {delta_path}")

    df = spark.read.format("delta").load(str(delta_path))
    raw_pii = sorted(RAW_PII_COLUMNS.intersection(df.columns))
    if raw_pii:
        raise ValueError(f"Refusing BI export: raw PII columns detected in {table_name}: {raw_pii}")

    excluded_hashes = sorted(BI_EXCLUDED_PSEUDONYMIZED_COLUMNS.intersection(df.columns))
    if excluded_hashes:
        df = df.drop(*excluded_hashes)

    col_defs = [f'"{field.name}" {_sqlite_type(field.dataType.simpleString())}' for field in df.schema.fields]
    conn.execute(f'DROP TABLE IF EXISTS "{table_name}"')
    conn.execute(f'CREATE TABLE "{table_name}" ({", ".join(col_defs)})')

    rows = df.collect()
    if rows:
        placeholders = ", ".join(["?"] * len(df.columns))
        col_list = ", ".join(f'"{c}"' for c in df.columns)
        payload = [tuple(_serialize_cell(r[c]) for c in df.columns) for r in rows]
        conn.executemany(
            f'INSERT INTO "{table_name}" ({col_list}) VALUES ({placeholders})',
            payload,
        )

    return {
        "table": table_name,
        "source_delta_path": str(delta_path),
        "rows_exported": len(rows),
        "columns_count": len(df.columns),
        "excluded_pseudonymized_columns": excluded_hashes,
    }


def _export_b7_ml_summary_table(
    lakehouse_root: Path,
    conn: sqlite3.Connection,
) -> dict[str, Any]:
    """Export aggregated B7 ML comparison metrics (strictly separated from Gold observations)."""
    summary_path = lakehouse_root / "models" / "spark_mllib" / "reports" / "b7_training_summary.json"
    table_name = "gold_ml_model_metrics"
    conn.execute(f'DROP TABLE IF EXISTS "{table_name}"')
    conn.execute(
        f"""
        CREATE TABLE "{table_name}" (
            model_name TEXT,
            model_family TEXT,
            is_selected INTEGER,
            split_name TEXT,
            rows_evaluated INTEGER,
            roc_auc REAL,
            pr_auc REAL,
            accuracy REAL,
            precision REAL,
            recall REAL,
            f1_score REAL,
            tp INTEGER,
            fp INTEGER,
            tn INTEGER,
            fn INTEGER,
            classification_threshold REAL,
            horizon_seconds INTEGER
        )
        """
    )

    if not summary_path.is_file():
        return {"table": table_name, "rows_exported": 0, "source_exists": False}

    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    training = summary.get("training") or {}
    selected_name = str(training.get("selected_model_name", ""))
    records: list[tuple[Any, ...]] = []

    for comp in training.get("model_comparisons") or []:
        m_name = str(comp["name"])
        m_fam = str(comp["family"])
        is_sel = 1 if m_name == selected_name else 0
        for split_label, m_dict in (
            ("train", comp.get("train_metrics")),
            ("validation", comp.get("validation_metrics")),
            ("test", training.get("test_metrics") if is_sel else None),
        ):
            if not m_dict:
                continue
            cm = m_dict.get("confusion_matrix") or {}
            records.append(
                (
                    m_name,
                    m_fam,
                    is_sel,
                    split_label,
                    m_dict.get("rows_evaluated"),
                    m_dict.get("roc_auc"),
                    m_dict.get("pr_auc"),
                    m_dict.get("accuracy"),
                    m_dict.get("precision"),
                    m_dict.get("recall"),
                    m_dict.get("f1_score"),
                    cm.get("tp"),
                    cm.get("fp"),
                    cm.get("tn"),
                    cm.get("fn"),
                    0.5,
                    7200,
                )
            )

    if records:
        conn.executemany(
            f'INSERT INTO "{table_name}" VALUES ({", ".join(["?"] * 17)})',
            records,
        )

    return {
        "table": table_name,
        "source_path": str(summary_path),
        "rows_exported": len(records),
        "source_exists": True,
    }


def export_gold_to_sqlite(
    config: GoldConfig | None = None,
    output_db_path: Path | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Atomically export Delta Gold tables and B7 ML metrics to a read-only serving SQLite DB."""
    cfg = config or GoldConfig.from_env()
    target_path = output_db_path or (cfg.lakehouse_root / DEFAULT_SERVING_DB_REL)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(".sqlite.tmp")
    if tmp_path.exists():
        tmp_path.unlink()

    owns_spark = spark is None
    active_spark = spark or build_delta_spark_session(cfg.to_delta_config(), with_kafka=False)
    try:
        conn = sqlite3.connect(str(tmp_path))
        try:
            exported: dict[str, Any] = {}
            for tbl_name, delta_p in (
                ("gold_funnel_cube", cfg.gold_funnel_cube_path),
                ("gold_session_features", cfg.gold_session_features_path),
                ("gold_kpi_hourly", cfg.gold_kpi_hourly_path),
            ):
                exported[tbl_name] = _export_delta_table_to_sqlite(
                    active_spark, delta_p, tbl_name, conn
                )

            exported["gold_ml_model_metrics"] = _export_b7_ml_summary_table(
                cfg.lakehouse_root, conn
            )

            # Metadata table documenting refresh timestamp and lineage
            conn.execute("DROP TABLE IF EXISTS _bi_export_metadata")
            conn.execute(
                """
                CREATE TABLE _bi_export_metadata (
                    exported_at_utc TEXT,
                    source_layer TEXT,
                    read_only_serving INTEGER,
                    tables_count INTEGER
                )
                """
            )
            exported_at = datetime.now(timezone.utc).isoformat()
            conn.execute(
                "INSERT INTO _bi_export_metadata VALUES (?, ?, ?, ?)",
                (exported_at, "delta_lake_gold", 1, len(exported)),
            )
            conn.commit()
        finally:
            conn.close()

        # Make serving DB world-readable so Superset non-root user can read it on `:ro` mount
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, target_path)
        return {
            "status": "OK",
            "serving_db_path": str(target_path),
            "size_bytes": int(target_path.stat().st_size),
            "exported_at_utc": exported_at,
            "tables": exported,
        }
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        if owns_spark:
            active_spark.stop()
