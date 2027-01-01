"""Strict ML data preparation and anti-leakage validation layer (Ticket B7).

Independent of Gold tables: validates any Spark DataFrame before training and
refuses to proceed if data are non-representative, corrupted, leaky, or missing
any required A2/A3 chronological split or class label.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, FloatType, NumericType

from ml.config import (
    EXCLUDED_SPLIT,
    FORBIDDEN_FEATURE_COLUMNS,
    ML_FEATURE_COLUMNS,
    REQUIRED_SPLITS,
    SPLIT_COLUMN,
    TARGET_COLUMN,
    MLConfig,
)


class DataValidationError(ValueError):
    """Raised when an ML dataset fails mandatory A2/A3/B7 validation gates."""


@dataclass
class DataValidationReport:
    """Structured audit report produced before any Spark MLlib training."""

    is_valid: bool
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "is_valid": self.is_valid,
            "errors": self.errors,
            "warnings": self.warnings,
            "stats": self.stats,
        }


def assert_feature_list_clean(feature_cols: tuple[str, ...] | list[str]) -> None:
    """Reject any forbidden, constant-at-t0, identifier, or post-t0 feature column."""
    cols = list(feature_cols)
    forbidden_used = sorted(set(cols).intersection(FORBIDDEN_FEATURE_COLUMNS))
    if forbidden_used:
        raise DataValidationError(
            f"Forbidden / leaky columns detected in feature list: {forbidden_used}"
        )
    missing_a3 = [c for c in ML_FEATURE_COLUMNS if c not in cols]
    extra = [c for c in cols if c not in ML_FEATURE_COLUMNS]
    if missing_a3 or extra:
        raise DataValidationError(
            f"Feature list must match exact 9 A3 features. Missing={missing_a3}, Extra={extra}"
        )


def _detect_session_id_col(df: DataFrame) -> str | None:
    for candidate in ("session_id_hash", "user_session_hash", "user_session"):
        if candidate in df.columns:
            return candidate
    return None


def prepare_ml_splits(
    raw_df: DataFrame,
    config: MLConfig,
) -> tuple[dict[str, DataFrame], dict[str, int]]:
    """Filter multi-user & right-censor-margin rows, cast features/label, and split chronologically.

    NEVER uses `randomSplit()`. Strictly routes rows by `temporal_split` (`train`, `validation`, `test`).
    """
    total_before = int(raw_df.count())
    df = raw_df

    multi_user_excluded = 0
    if "is_multi_user_session" in df.columns:
        multi_user_excluded = int(df.filter(F.col("is_multi_user_session") != 0).count())
        df = df.filter(F.col("is_multi_user_session") == 0)
    elif "session_quality_status" in df.columns:
        multi_user_excluded = int(df.filter(F.col("session_quality_status") == "MULTI_USER_SPLIT").count())
        df = df.filter(F.col("session_quality_status") != "MULTI_USER_SPLIT")

    right_censor_margin_excluded = 0
    if SPLIT_COLUMN in df.columns:
        right_censor_margin_excluded = int(df.filter(F.col(SPLIT_COLUMN) == EXCLUDED_SPLIT).count())
        df = df.filter(F.col(SPLIT_COLUMN) != EXCLUDED_SPLIT)

    # Cast the 9 causal features and binary target cleanly to double for Spark MLlib
    select_exprs = []
    for col_name in ML_FEATURE_COLUMNS:
        if col_name in df.columns:
            select_exprs.append(F.col(col_name).cast("double").alias(col_name))
    if TARGET_COLUMN in df.columns:
        select_exprs.append(F.col(TARGET_COLUMN).cast("double").alias("label"))
        select_exprs.append(F.col(TARGET_COLUMN).cast("int").alias(TARGET_COLUMN))
    if SPLIT_COLUMN in df.columns:
        select_exprs.append(F.col(SPLIT_COLUMN))
    for meta_col in ("session_id_hash", "user_session_hash", "user_session", "t0_first_cart_time", "max_feature_event_time", "session_start_time"):
        if meta_col in df.columns:
            select_exprs.append(F.col(meta_col))

    prepared = df.select(*select_exprs)
    splits = {
        split_name: prepared.filter(F.col(SPLIT_COLUMN) == F.lit(split_name))
        for split_name in REQUIRED_SPLITS
    }

    prep_stats = {
        "rows_before_filtering": total_before,
        "multi_user_sessions_excluded": multi_user_excluded,
        "right_censor_margin_excluded": right_censor_margin_excluded,
        "rows_after_filtering": int(prepared.count()),
    }
    return splits, prep_stats


def validate_ml_dataset(
    raw_df: DataFrame,
    config: MLConfig,
    feature_cols: tuple[str, ...] = ML_FEATURE_COLUMNS,
) -> DataValidationReport:
    """Run all 10 mandatory B7 data quality, anti-leakage, and split representativeness gates."""
    errors: list[str] = []
    warnings: list[str] = []
    stats: dict[str, Any] = {}

    # 1. Validate requested feature list (blocks constant/forbidden columns)
    try:
        assert_feature_list_clean(feature_cols)
    except DataValidationError as exc:
        errors.append(str(exc))
        return DataValidationReport(is_valid=False, errors=errors, warnings=warnings, stats=stats)

    # 2. Required columns present
    required_cols = list(feature_cols) + [TARGET_COLUMN, SPLIT_COLUMN]
    missing_cols = [c for c in required_cols if c not in raw_df.columns]
    if missing_cols:
        errors.append(f"Missing required ML columns: {missing_cols}")
        return DataValidationReport(is_valid=False, errors=errors, warnings=warnings, stats=stats)

    # Note raw identifier presence in source (never passed to model)
    raw_id_cols = [c for c in ("user_id", "user_session") if c in raw_df.columns]
    if raw_id_cols:
        warnings.append(
            f"Source contains raw identifier columns {raw_id_cols}; strictly excluded from ML features."
        )
    stats["raw_identifier_columns_in_source"] = raw_id_cols

    # 3. Verify numeric types for the 9 features and target
    schema_map = {f.name: f.dataType for f in raw_df.schema.fields}
    non_numeric = [
        c for c in list(feature_cols) + [TARGET_COLUMN]
        if not isinstance(schema_map[c], NumericType)
    ]
    if non_numeric:
        errors.append(f"Non-numeric feature/target columns detected: {non_numeric}")

    # 4. Anti-leakage checks on raw timestamps before filtering
    if "max_feature_event_time" in raw_df.columns and "t0_first_cart_time" in raw_df.columns:
        leaked_rows = int(raw_df.filter(F.col("max_feature_event_time") > F.col("t0_first_cart_time")).count())
        stats["temporal_leakage_rows"] = leaked_rows
        if leaked_rows > 0:
            errors.append(f"Temporal data leakage detected: {leaked_rows} rows have max_feature_event_time > t0_first_cart_time.")
    if "session_start_time" in raw_df.columns and "t0_first_cart_time" in raw_df.columns:
        bad_start = int(raw_df.filter(F.col("session_start_time") > F.col("t0_first_cart_time")).count())
        stats["session_start_after_t0_rows"] = bad_start
        if bad_start > 0:
            errors.append(f"Temporal inconsistency detected: {bad_start} rows have session_start_time > t0_first_cart_time.")

    # 5. Prepare splits (excluding multi-user and right_censor_margin)
    splits, prep_stats = prepare_ml_splits(raw_df, config)
    stats.update(prep_stats)

    if prep_stats["rows_after_filtering"] == 0:
        errors.append("Dataset has 0 rows after excluding multi-user and right_censor_margin sessions.")
        return DataValidationReport(is_valid=False, errors=errors, warnings=warnings, stats=stats)

    filtered_union = splits["train"].unionByName(splits["validation"]).unionByName(splits["test"])

    # 6. Duplicate session detection
    sess_col = _detect_session_id_col(filtered_union)
    if sess_col is not None:
        total_f = int(filtered_union.count())
        distinct_f = int(filtered_union.select(sess_col).distinct().count())
        dup_sessions = total_f - distinct_f
        stats["session_id_column"] = sess_col
        stats["duplicate_sessions"] = dup_sessions
        if dup_sessions > 0:
            errors.append(f"Duplicate sessions detected on '{sess_col}': {dup_sessions} duplicates.")

    # 7. Null, NaN, and Infinity checks across features & target
    null_counts: dict[str, int] = {}
    non_finite_counts: dict[str, int] = {}
    for c in list(feature_cols) + [TARGET_COLUMN]:
        n_null = int(filtered_union.filter(F.col(c).isNull()).count())
        if n_null > 0:
            null_counts[c] = n_null
        col_type = schema_map.get(c)
        if isinstance(col_type, (DoubleType, FloatType)):
            n_bad = int(
                filtered_union.filter(
                    F.isnan(F.col(c))
                    | (F.col(c) == F.lit(float("inf")))
                    | (F.col(c) == F.lit(float("-inf")))
                ).count()
            )
            if n_bad > 0:
                non_finite_counts[c] = n_bad

    stats["null_counts"] = null_counts
    stats["non_finite_counts"] = non_finite_counts

    if TARGET_COLUMN in null_counts:
        errors.append(f"Null values found in target column '{TARGET_COLUMN}': {null_counts[TARGET_COLUMN]}")
    feature_nulls = {k: v for k, v in null_counts.items() if k != TARGET_COLUMN}
    if feature_nulls and not config.allow_null_imputation:
        errors.append(f"Null values found in feature columns (imputation disabled): {feature_nulls}")
    elif feature_nulls:
        warnings.append(f"Null values in features will be imputed strictly from train median: {feature_nulls}")

    if non_finite_counts:
        errors.append(f"NaN or +/-Infinity values detected: {non_finite_counts}")

    # 8. Binary target check ({0, 1} only)
    invalid_labels = int(
        filtered_union.filter(
            F.col(TARGET_COLUMN).isNotNull() & (~F.col(TARGET_COLUMN).isin(0, 1))
        ).count()
    )
    stats["invalid_label_rows"] = invalid_labels
    if invalid_labels > 0:
        errors.append(f"Non-binary target values detected in '{TARGET_COLUMN}': {invalid_labels} rows.")

    # 9. Chronological split volumes, class balance, and non-overlap checks
    split_summary: dict[str, dict[str, Any]] = {}
    t0_bounds: dict[str, tuple[Any, Any]] = {}
    for s_name in REQUIRED_SPLITS:
        s_df = splits[s_name]
        cnt = int(s_df.count())
        pos = int(s_df.filter(F.col(TARGET_COLUMN) == 1).count())
        neg = int(s_df.filter(F.col(TARGET_COLUMN) == 0).count())
        entry: dict[str, Any] = {
            "rows": cnt,
            "positives": pos,
            "negatives": neg,
            "positive_rate": round(pos / cnt, 6) if cnt > 0 else None,
        }
        if "t0_first_cart_time" in s_df.columns and cnt > 0:
            b = s_df.agg(
                F.min("t0_first_cart_time").alias("mn"),
                F.max("t0_first_cart_time").alias("mx"),
            ).collect()[0]
            t0_bounds[s_name] = (b["mn"], b["mx"])
            entry["t0_min_utc"] = str(b["mn"])
            entry["t0_max_utc"] = str(b["mx"])
        split_summary[s_name] = entry

        if cnt < config.min_rows_per_split:
            errors.append(
                f"Split '{s_name}' has {cnt} rows (< required minimum {config.min_rows_per_split}); "
                "dataset is not representative for training/evaluation."
            )
        if cnt > 0 and (pos == 0 or neg == 0):
            errors.append(
                f"Split '{s_name}' lacks binary class diversity (positives={pos}, negatives={neg})."
            )

    stats["splits"] = split_summary

    # Strict non-overlap chronological ordering check
    if all(s in t0_bounds for s in REQUIRED_SPLITS):
        tr_min, tr_max = t0_bounds["train"]
        va_min, va_max = t0_bounds["validation"]
        te_min, te_max = t0_bounds["test"]
        if not (tr_max < va_min and va_max < te_min):
            errors.append(
                f"Chronological split overlap detected: train_max={tr_max}, "
                f"val=[{va_min}, {va_max}], test_min={te_min}."
            )
        if config.enforce_a3_date_bounds:
            # Verify exact A3 boundaries on UTC timestamps
            bad_tr = int(splits["train"].filter(F.col("t0_first_cart_time") >= F.to_timestamp(F.lit(config.train_end_utc))).count())
            bad_va = int(
                splits["validation"].filter(
                    (F.col("t0_first_cart_time") < F.to_timestamp(F.lit(config.train_end_utc)))
                    | (F.col("t0_first_cart_time") >= F.to_timestamp(F.lit(config.validation_end_utc)))
                ).count()
            )
            bad_te = int(
                splits["test"].filter(
                    (F.col("t0_first_cart_time") < F.to_timestamp(F.lit(config.validation_end_utc)))
                    | (F.col("t0_first_cart_time") >= F.to_timestamp(F.lit(config.test_end_utc)))
                ).count()
            )
            if bad_tr + bad_va + bad_te > 0:
                errors.append(
                    f"Split timestamps violate A3 chronological boundaries "
                    f"(bad_train={bad_tr}, bad_val={bad_va}, bad_test={bad_te})."
                )
            # Also catch corrupted pre-2019 timestamps (e.g., 1970 pandas us/ns bug)
            pre_2019 = int(
                filtered_union.filter(
                    F.col("t0_first_cart_time") < F.to_timestamp(F.lit("2019-10-01 00:00:00"))
                ).count()
            )
            if pre_2019 > 0:
                errors.append(
                    f"Corrupted pre-2019 timestamps detected in t0_first_cart_time: {pre_2019} rows "
                    f"(min observed={tr_min})."
                )

    return DataValidationReport(
        is_valid=len(errors) == 0,
        errors=errors,
        warnings=warnings,
        stats=stats,
    )
