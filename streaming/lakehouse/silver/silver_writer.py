"""Idempotent Delta Lake writers for Silver tables and quarantine (Ticket B5)."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from streaming.lakehouse.delta_tables import is_delta_table


def write_silver_events_idempotent(
    spark: SparkSession,
    silver_events_df: DataFrame,
    target_path: str,
) -> None:
    """Idempotent Delta write for `silver_events` using MERGE on dedup key."""
    path_obj = Path(target_path)
    path_obj.mkdir(parents=True, exist_ok=True)
    if not is_delta_table(path_obj):
        (
            silver_events_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "false")
            .save(target_path)
        )
        return

    from delta.tables import DeltaTable

    target = DeltaTable.forPath(spark, target_path)
    (
        target.alias("tgt")
        .merge(
            silver_events_df.alias("src"),
            "tgt.user_session_hash = src.user_session_hash "
            "AND tgt.product_id = src.product_id "
            "AND tgt.event_time = src.event_time",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def write_silver_sessions_idempotent(
    spark: SparkSession,
    silver_sessions_df: DataFrame,
    target_path: str,
) -> None:
    """Idempotent Delta write for `silver_sessions` using MERGE on `session_id_hash`."""
    path_obj = Path(target_path)
    path_obj.mkdir(parents=True, exist_ok=True)
    if not is_delta_table(path_obj):
        silver_sessions_df.write.format("delta").mode("overwrite").save(target_path)
        return

    from delta.tables import DeltaTable

    target = DeltaTable.forPath(spark, target_path)
    (
        target.alias("tgt")
        .merge(
            silver_sessions_df.alias("src"),
            "tgt.session_id_hash = src.session_id_hash",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def write_quarantine_idempotent(
    spark: SparkSession,
    quarantine_df: DataFrame,
    target_path: str,
) -> int:
    """Persist rejected records traceably in a Delta quarantine table."""
    count = int(quarantine_df.count())
    if count == 0:
        # Ensure directory exists even when zero invalid rows
        Path(target_path).mkdir(parents=True, exist_ok=True)
        return 0
    path_obj = Path(target_path)
    path_obj.mkdir(parents=True, exist_ok=True)
    if not is_delta_table(path_obj):
        quarantine_df.write.format("delta").mode("overwrite").save(target_path)
    else:
        from delta.tables import DeltaTable

        target = DeltaTable.forPath(spark, target_path)
        (
            target.alias("tgt")
            .merge(
                quarantine_df.alias("src"),
                "tgt.source_topic = src.source_topic "
                "AND tgt.source_partition = src.source_partition "
                "AND tgt.source_offset = src.source_offset",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
    return count
