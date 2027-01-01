"""Idempotent Delta Lake writers with targeted period recomputation for Gold (B6).

Never performs blind global overwrites on existing tables. Uses atomic Delta `MERGE`
with optional `whenNotMatchedBySourceDelete(condition=...)` scoped strictly to the
recomputed UTC window `[period_start, period_end)` so untouched periods remain intact.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from streaming.lakehouse.delta_tables import is_delta_table
from streaming.lakehouse.gold.funnel_cube import GOLD_FUNNEL_CUBE_SCHEMA
from streaming.lakehouse.gold.hourly_kpis import GOLD_KPI_HOURLY_SCHEMA
from streaming.lakehouse.gold.session_features import GOLD_SESSION_FEATURES_SCHEMA


def _build_period_condition(
    ts_col: str,
    period_start: str | None,
    period_end: str | None,
) -> str | None:
    clauses: list[str] = []
    if period_start is not None:
        clauses.append(f"tgt.{ts_col} >= TIMESTAMP '{period_start}'")
    if period_end is not None:
        clauses.append(f"tgt.{ts_col} < TIMESTAMP '{period_end}'")
    return " AND ".join(clauses) if clauses else None


def _write_gold_table_idempotent(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
    schema: StructType,
    partition_col: str,
    merge_key_col: str,
    period_ts_col: str,
    period_start: str | None = None,
    period_end: str | None = None,
) -> int:
    """Idempotent Delta MERGE for a Gold table with optional scoped period replacement."""
    path_obj = Path(target_path)
    path_obj.mkdir(parents=True, exist_ok=True)

    if not is_delta_table(path_obj):
        if df.rdd.isEmpty():
            empty = spark.createDataFrame([], schema=schema)
            (
                empty.write.format("delta")
                .mode("ignore")
                .partitionBy(partition_col)
                .save(target_path)
            )
        else:
            (
                df.write.format("delta")
                .mode("ignore")
                .partitionBy(partition_col)
                .save(target_path)
            )
        return int(spark.read.format("delta").load(target_path).count())

    from delta.tables import DeltaTable

    target = DeltaTable.forPath(spark, target_path)
    merge_builder = (
        target.alias("tgt")
        .merge(df.alias("src"), f"tgt.{merge_key_col} = src.{merge_key_col}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
    )

    period_cond = _build_period_condition(period_ts_col, period_start, period_end)
    if period_cond is not None:
        merge_builder = merge_builder.whenNotMatchedBySourceDelete(condition=period_cond)

    merge_builder.execute()
    return int(spark.read.format("delta").load(target_path).count())


def write_gold_funnel_cube(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
    period_start: str | None = None,
    period_end: str | None = None,
) -> int:
    """Idempotent write/recompute for `gold_funnel_cube` partitioned by `event_date`."""
    return _write_gold_table_idempotent(
        spark=spark,
        df=df,
        target_path=target_path,
        schema=GOLD_FUNNEL_CUBE_SCHEMA,
        partition_col="event_date",
        merge_key_col="cube_key_hash",
        period_ts_col="hour_timestamp",
        period_start=period_start,
        period_end=period_end,
    )


def write_gold_session_features(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
    period_start: str | None = None,
    period_end: str | None = None,
) -> int:
    """Idempotent write/recompute for `gold_session_features` partitioned by `t0_date`."""
    return _write_gold_table_idempotent(
        spark=spark,
        df=df,
        target_path=target_path,
        schema=GOLD_SESSION_FEATURES_SCHEMA,
        partition_col="t0_date",
        merge_key_col="session_id_hash",
        period_ts_col="t0_first_cart_time",
        period_start=period_start,
        period_end=period_end,
    )


def write_gold_kpi_hourly(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
    period_start: str | None = None,
    period_end: str | None = None,
) -> int:
    """Idempotent write/recompute for `gold_kpi_hourly` partitioned by `event_date`."""
    return _write_gold_table_idempotent(
        spark=spark,
        df=df,
        target_path=target_path,
        schema=GOLD_KPI_HOURLY_SCHEMA,
        partition_col="event_date",
        merge_key_col="hour_timestamp",
        period_ts_col="hour_timestamp",
        period_start=period_start,
        period_end=period_end,
    )
