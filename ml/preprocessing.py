"""Spark MLlib preprocessing stages (learned strictly on train split) (Ticket B7).

All stateful transformations (`Imputer`, `StandardScaler`) are placed inside a
`pyspark.ml.Pipeline` fitted EXCLUSIVELY on the `train` DataFrame and then applied
via `.transform()` to `validation` and `test` (zero data leakage).
"""

from __future__ import annotations

from typing import Any

from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler

from ml.config import ML_FEATURE_COLUMNS
from ml.data_validation import assert_feature_list_clean


def build_preprocessing_stages(
    feature_cols: tuple[str, ...] = ML_FEATURE_COLUMNS,
    use_imputer: bool = False,
    use_scaler: bool = False,
    output_features_col: str = "features",
) -> list[Any]:
    """Build minimal, justified Spark MLlib preprocessing stages for the 9 A3 features.

    - `Imputer` (median, learned strictly on train) is added only when `use_imputer=True`.
    - `VectorAssembler` uses `handleInvalid="error"` so unexpected NaN/NULL never silently pass.
    - `StandardScaler` (mean + std learned strictly on train) is added for linear models
      (`LogisticRegression`) and omitted for scale-invariant tree ensembles (`RF`, `GBT`).
    """
    assert_feature_list_clean(feature_cols)
    stages: list[Any] = []
    cols_for_assembler = list(feature_cols)

    if use_imputer:
        imputed_cols = [f"{c}_imputed" for c in feature_cols]
        imputer = Imputer(
            strategy="median",
            inputCols=list(feature_cols),
            outputCols=imputed_cols,
        )
        stages.append(imputer)
        cols_for_assembler = imputed_cols

    assembler_out = "raw_features" if use_scaler else output_features_col
    assembler = VectorAssembler(
        inputCols=cols_for_assembler,
        outputCol=assembler_out,
        handleInvalid="error",
    )
    stages.append(assembler)

    if use_scaler:
        scaler = StandardScaler(
            inputCol=assembler_out,
            outputCol=output_features_col,
            withMean=True,
            withStd=True,
        )
        stages.append(scaler)

    return stages
