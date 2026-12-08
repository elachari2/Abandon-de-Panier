"""Verifiable tests for Ticket 1: Dataset Acquisition & Analytics Setup."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path

from analytics.src.dataset_config import (
    ANALYTICS_DATA_DIR,
    ANALYTICS_RAW_DATA_DIR,
    ANALYTICS_ROOT,
    CANONICAL_RAW_DATA_DIR,
    EXPECTED_REES46_COLUMNS,
    NOTEBOOKS_DIR,
    PROCESSED_DATA_DIR,
    PROJECT_ROOT,
    REPORTS_DIR,
    SAMPLES_DATA_DIR,
    TESTS_DIR,
    check_disk_space,
    check_python_environment,
    get_raw_data_dir,
    inspect_csv_header,
    list_raw_csv_files,
)


class TestTicket1Setup(unittest.TestCase):
    """Validate analytics directory structure, requirements, README, and data access."""

    def test_analytics_directory_structure_exists(self) -> None:
        required_dirs = (
            ANALYTICS_ROOT,
            NOTEBOOKS_DIR,
            REPORTS_DIR,
            ANALYTICS_ROOT / "src",
            TESTS_DIR,
            ANALYTICS_DATA_DIR,
            ANALYTICS_RAW_DATA_DIR,
            PROCESSED_DATA_DIR,
            SAMPLES_DATA_DIR,
        )
        for directory in required_dirs:
            self.assertTrue(directory.is_dir(), f"Missing directory: {directory}")

    def test_required_documentation_and_requirements_exist(self) -> None:
        readme = ANALYTICS_ROOT / "README.md"
        requirements = ANALYTICS_ROOT / "requirements.txt"
        raw_readme = ANALYTICS_RAW_DATA_DIR / "README.md"

        for file_path in (readme, requirements, raw_readme):
            self.assertTrue(file_path.is_file(), f"Missing file: {file_path}")
            self.assertGreater(file_path.stat().st_size, 0, f"Empty file: {file_path}")

    def test_no_duplicate_raw_dataset_in_analytics_raw(self) -> None:
        duplicate_csvs = list(ANALYTICS_RAW_DATA_DIR.glob("*.csv"))
        self.assertEqual(
            duplicate_csvs,
            [],
            f"Raw dataset should not be duplicated into analytics/data/raw: {duplicate_csvs}",
        )

    def test_canonical_raw_dataset_exists_and_header_matches(self) -> None:
        oct_file = CANONICAL_RAW_DATA_DIR / "2019-Oct.csv"
        self.assertTrue(oct_file.is_file(), f"Expected REES46 dataset at {oct_file}")
        self.assertGreater(oct_file.stat().st_size, 0)

        resolved_dir = get_raw_data_dir()
        self.assertEqual(resolved_dir, CANONICAL_RAW_DATA_DIR)

        csv_files = list_raw_csv_files(resolved_dir)
        self.assertTrue(any(item["name"] == "2019-Oct.csv" for item in csv_files))

        header_info = inspect_csv_header(oct_file)
        self.assertEqual(tuple(header_info["columns"]), EXPECTED_REES46_COLUMNS)
        self.assertTrue(header_info["matches_expected_rees46"])

    def test_env_override_and_header_validation_on_temp_csv(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            sample_csv = tmp_path / "mini.csv"
            sample_csv.write_text(
                ",".join(EXPECTED_REES46_COLUMNS) + "\n",
                encoding="utf-8",
            )
            previous = os.environ.get("REES46_RAW_DIR")
            os.environ["REES46_RAW_DIR"] = str(tmp_path)
            try:
                self.assertEqual(get_raw_data_dir(), tmp_path.resolve())
                files = list_raw_csv_files()
                self.assertEqual(len(files), 1)
                self.assertTrue(inspect_csv_header(sample_csv)["matches_expected_rees46"])
            finally:
                if previous is None:
                    os.environ.pop("REES46_RAW_DIR", None)
                else:
                    os.environ["REES46_RAW_DIR"] = previous

    def test_disk_and_python_environment_checks(self) -> None:
        disk = check_disk_space(PROJECT_ROOT)
        self.assertGreater(disk["total_gb"], 0)
        self.assertGreaterEqual(disk["free_gb"], 0)

        env = check_python_environment()
        self.assertIn("pandas", env["packages"])
        self.assertIsNotNone(env["packages"]["pandas"])
        self.assertIsNotNone(env["packages"]["numpy"])

    def test_existing_docker_and_root_files_preserved(self) -> None:
        self.assertTrue((PROJECT_ROOT / "docker-compose.yml").is_file())
        self.assertTrue((PROJECT_ROOT / "requirements.txt").is_file())
        self.assertTrue(
            (PROJECT_ROOT / "infrastructure" / "postgres" / "init" / "001_catalog.sql").is_file()
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
