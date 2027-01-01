"""Modular Apache Spark Structured Streaming package for Panier Abandon (Ticket B3)."""

from streaming.spark.config import SparkStreamingConfig
from streaming.spark.spark_session import build_spark_session

__all__ = ["SparkStreamingConfig", "build_spark_session"]
