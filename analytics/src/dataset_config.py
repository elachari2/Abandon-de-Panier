"""Dataset path resolution and environment verification utilities (Sprint 1)."""

from __future__ import annotations

import importlib.metadata
import os
import shutil
import sys
from pathlib import Path
from typing import Any

import pandas as pd

ANALYTICS_ROOT: Path = Path(__file__).resolve().parents[1]
PROJECT_ROOT: Path = ANALYTICS_ROOT.parent

CANONICAL_RAW_DATA_DIR: Path = PROJECT_ROOT / "data" / "raw"
CANONICAL_PROCESSED_DATA_DIR: Path = PROJECT_ROOT / "data" / "processed"
CANONICAL_ML_DATASET_PATH: Path = CANONICAL_PROCESSED_DATA_DIR / "session_features_oct2019_spark.parquet"
ANALYTICS_DATA_DIR: Path = ANALYTICS_ROOT / "data"
ANALYTICS_RAW_DATA_DIR: Path = ANALYTICS_DATA_DIR / "raw"
PROCESSED_DATA_DIR: Path = ANALYTICS_DATA_DIR / "processed"
SAMPLES_DATA_DIR: Path = ANALYTICS_DATA_DIR / "samples"
NOTEBOOKS_DIR: Path = ANALYTICS_ROOT / "notebooks"
REPORTS_DIR: Path = ANALYTICS_ROOT / "reports"
TESTS_DIR: Path = ANALYTICS_ROOT / "tests"

EXPECTED_REES46_COLUMNS: tuple[str, ...] = (
    "event_time",
    "event_type",
    "product_id",
    "category_id",
    "category_code",
    "brand",
    "price",
    "user_id",
    "user_session",
)

ANALYTICS_PACKAGES: tuple[str, ...] = (
    "pandas",
    "numpy",
    "python-dotenv",
    "matplotlib",
    "seaborn",
    "pyarrow",
    "ipykernel",
    "jupyterlab",
    "pytest",
)


def get_raw_data_dir() -> Path:
    """Return the raw dataset directory without duplicating root raw files."""
    env_override = os.getenv("REES46_RAW_DIR")
    if env_override:
        return Path(env_override).expanduser().resolve()
    if CANONICAL_RAW_DATA_DIR.exists() and any(CANONICAL_RAW_DATA_DIR.glob("*.csv")):
        return CANONICAL_RAW_DATA_DIR
    return ANALYTICS_RAW_DATA_DIR


def list_raw_csv_files(raw_dir: Path | None = None) -> list[dict[str, Any]]:
    """List available CSV files in the raw data directory with exact byte sizes."""
    target_dir = raw_dir if raw_dir is not None else get_raw_data_dir()
    if not target_dir.exists():
        return []

    files: list[dict[str, Any]] = []
    for csv_path in sorted(target_dir.glob("*.csv")):
        size_bytes = csv_path.stat().st_size
        files.append(
            {
                "name": csv_path.name,
                "path": str(csv_path),
                "size_bytes": size_bytes,
                "size_gb": round(size_bytes / 1_000_000_000, 3),
                "size_gib": round(size_bytes / (1024**3), 3),
            }
        )
    return files


def inspect_csv_header(csv_path: Path) -> dict[str, Any]:
    """Read only the CSV header (`nrows=0`) to verify columns safely on large files."""
    header_df = pd.read_csv(csv_path, nrows=0)
    columns = list(header_df.columns)
    return {
        "path": str(csv_path),
        "columns": columns,
        "matches_expected_rees46": tuple(columns) == EXPECTED_REES46_COLUMNS,
    }


def check_disk_space(target_path: Path | None = None) -> dict[str, float]:
    """Return disk capacity metrics in decimal GB for the target path."""
    path_to_check = target_path if target_path is not None else PROJECT_ROOT
    usage = shutil.disk_usage(path_to_check)
    return {
        "total_gb": round(usage.total / 1_000_000_000, 2),
        "used_gb": round(usage.used / 1_000_000_000, 2),
        "free_gb": round(usage.free / 1_000_000_000, 2),
    }


def check_python_environment(
    packages: tuple[str, ...] = ANALYTICS_PACKAGES,
) -> dict[str, Any]:
    """Check Python runtime and installed status/versions of analytics packages."""
    package_status: dict[str, str | None] = {}
    for pkg in packages:
        try:
            package_status[pkg] = importlib.metadata.version(pkg)
        except importlib.metadata.PackageNotFoundError:
            package_status[pkg] = None

    return {
        "python_version": sys.version.split()[0],
        "executable": sys.executable,
        "packages": package_status,
    }


def run_setup_audit() -> dict[str, Any]:
    """Run a non-destructive audit of paths, disk space, dataset, and Python env."""
    raw_dir = get_raw_data_dir()
    csv_files = list_raw_csv_files(raw_dir)
    headers = [inspect_csv_header(Path(entry["path"])) for entry in csv_files]
    return {
        "project_root": str(PROJECT_ROOT),
        "analytics_root": str(ANALYTICS_ROOT),
        "resolved_raw_dir": str(raw_dir),
        "disk_space": check_disk_space(PROJECT_ROOT),
        "raw_csv_files": csv_files,
        "csv_headers": headers,
        "python_env": check_python_environment(),
    }


if __name__ == "__main__":
    import json

    print(json.dumps(run_setup_audit(), indent=2, ensure_ascii=False))
