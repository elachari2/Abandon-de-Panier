"""Spark MLlib 3.5.3 binary classification model builders (Ticket B7).

Implements the 3 mandatory models using official `pyspark.ml.classification` APIs:
1. `LogisticRegression` (with `StandardScaler` learned on train)
2. `RandomForestClassifier` (scale-invariant, no unnecessary scaler)
3. `GBTClassifier` (scale-invariant, Spark 3.5.3 compatible)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from pyspark.ml import Pipeline
from pyspark.ml.classification import (
    GBTClassifier,
    LogisticRegression,
    RandomForestClassifier,
)

from ml.config import ML_FEATURE_COLUMNS, ModelHyperparams
from ml.preprocessing import build_preprocessing_stages


@dataclass(frozen=True)
class ModelSpec:
    """Self-describing Spark MLlib candidate model specification."""

    name: str
    family: str
    pipeline: Pipeline
    params: dict[str, Any]
    uses_scaler: bool
    uses_imputer: bool


def build_candidate_models(
    hyperparams: ModelHyperparams | None = None,
    feature_cols: tuple[str, ...] = ML_FEATURE_COLUMNS,
    use_imputer: bool = False,
) -> list[ModelSpec]:
    """Build the 3 standardized Spark MLlib classification pipelines."""
    hp = hyperparams or ModelHyperparams()

    # 1. Logistic Regression (reference linear model with train-only standardization)
    lr_stages = build_preprocessing_stages(
        feature_cols=feature_cols,
        use_imputer=use_imputer,
        use_scaler=True,
        output_features_col="features",
    )
    lr = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        maxIter=hp.lr_max_iter,
        regParam=hp.lr_reg_param,
        elasticNetParam=hp.lr_elastic_net_param,
        standardization=False,  # Explicit StandardScaler stage already applied
    )
    lr_spec = ModelSpec(
        name="logistic_regression",
        family="LogisticRegression",
        pipeline=Pipeline(stages=[*lr_stages, lr]),
        params={
            "maxIter": hp.lr_max_iter,
            "regParam": hp.lr_reg_param,
            "elasticNetParam": hp.lr_elastic_net_param,
            "standardization_stage": "StandardScaler(withMean=True,withStd=True)",
        },
        uses_scaler=True,
        uses_imputer=use_imputer,
    )

    # 2. Random Forest Classifier (non-linear bagging ensemble)
    rf_stages = build_preprocessing_stages(
        feature_cols=feature_cols,
        use_imputer=use_imputer,
        use_scaler=False,
        output_features_col="features",
    )
    rf = RandomForestClassifier(
        featuresCol="features",
        labelCol="label",
        numTrees=hp.rf_num_trees,
        maxDepth=hp.rf_max_depth,
        minInstancesPerNode=hp.rf_min_instances_per_node,
        seed=hp.seed,
    )
    rf_spec = ModelSpec(
        name="random_forest",
        family="RandomForestClassifier",
        pipeline=Pipeline(stages=[*rf_stages, rf]),
        params={
            "numTrees": hp.rf_num_trees,
            "maxDepth": hp.rf_max_depth,
            "minInstancesPerNode": hp.rf_min_instances_per_node,
            "seed": hp.seed,
        },
        uses_scaler=False,
        uses_imputer=use_imputer,
    )

    # 3. Gradient-Boosted Trees Classifier (non-linear boosting ensemble)
    gbt_stages = build_preprocessing_stages(
        feature_cols=feature_cols,
        use_imputer=use_imputer,
        use_scaler=False,
        output_features_col="features",
    )
    gbt = GBTClassifier(
        featuresCol="features",
        labelCol="label",
        maxIter=hp.gbt_max_iter,
        maxDepth=hp.gbt_max_depth,
        stepSize=hp.gbt_step_size,
        minInstancesPerNode=hp.gbt_min_instances_per_node,
        seed=hp.seed,
    )
    gbt_spec = ModelSpec(
        name="gbt_classifier",
        family="GBTClassifier",
        pipeline=Pipeline(stages=[*gbt_stages, gbt]),
        params={
            "maxIter": hp.gbt_max_iter,
            "maxDepth": hp.gbt_max_depth,
            "stepSize": hp.gbt_step_size,
            "minInstancesPerNode": hp.gbt_min_instances_per_node,
            "seed": hp.seed,
        },
        uses_scaler=False,
        uses_imputer=use_imputer,
    )

    return [lr_spec, rf_spec, gbt_spec]
