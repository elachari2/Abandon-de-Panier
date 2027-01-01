"""SparkSession builder compatible with Windows JDK 17 and Linux Spark containers (B3)."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from streaming.spark.config import SparkStreamingConfig


def _detect_java_home() -> str | None:
    """Return JAVA_HOME if set, or probe common Eclipse Temurin JDK 17 install paths."""
    existing = os.getenv("JAVA_HOME")
    if existing and Path(existing).is_dir():
        return existing
    adoptium_root = Path(r"C:\Program Files\Eclipse Adoptium")
    if adoptium_root.is_dir():
        candidates = sorted(adoptium_root.glob("jdk-17*"), reverse=True)
        if candidates:
            return str(candidates[0])
    return None


def _resolve_kafka_jar_classpath(config: SparkStreamingConfig) -> str | None:
    """Build a classpath string from local pre-cached Kafka JARs if available."""
    candidate_dirs: list[Path] = []
    if config.kafka_jars_dir is not None:
        candidate_dirs.append(config.kafka_jars_dir)
    candidate_dirs.append(Path("/opt/spark-kafka-jars"))
    candidate_dirs.append(Path.home() / ".ivy2" / "jars")

    for directory in candidate_dirs:
        if directory.is_dir():
            jars = sorted(str(p) for p in directory.glob("*.jar"))
            if any("spark-sql-kafka" in j for j in jars):
                sep = ";" if os.name == "nt" else ":"
                return sep.join(jars)
    return None


def build_spark_session(
    config: SparkStreamingConfig,
    with_kafka: bool = True,
) -> SparkSession:
    """Create and configure a SparkSession for Structured Streaming (no Delta Lake in B3)."""
    java_home = _detect_java_home()
    if java_home and not os.getenv("JAVA_HOME"):
        os.environ["JAVA_HOME"] = java_home
        os.environ["PATH"] = f"{Path(java_home) / 'bin'}{os.pathsep}{os.getenv('PATH', '')}"

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.master(config.spark_master)
        .appName(config.app_name)
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )

    if with_kafka:
        classpath = _resolve_kafka_jar_classpath(config)
        if classpath:
            builder = builder.config("spark.driver.extraClassPath", classpath)
            if os.name != "nt":
                builder = builder.config("spark.executor.extraClassPath", classpath)
        else:
            builder = builder.config("spark.jars.packages", config.kafka_package)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(config.log_level)
    return spark
