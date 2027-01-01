"""The candidate models. Each recipe returns a function from payments to probabilities.

Sources of the scorecard and of the boosted trees:
  Lou et al. (2013), Accurate Intelligible Models with Pairwise Interactions,
      https://doi.org/10.1145/2487575.2487579
  Nori et al. (2019), InterpretML: A Unified Framework for Machine Learning Interpretability,
      https://arxiv.org/abs/1909.09223
  Prokhorenkova et al. (2018), CatBoost: unbiased boosting with categorical features,
      https://arxiv.org/abs/1706.09516
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import numpy as np
import polars as pl
from catboost import CatBoostClassifier
from interpret.glassbox import ExplainableBoostingClassifier
from sklearn.compose import make_column_transformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from fraud_ml.history import Days
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.scorecard import Scorecard

type Predict = Callable[[pl.DataFrame], np.ndarray]

NAMES = ("channel", "category")
NUMBERS = tuple(name for name in FEATURES if name not in NAMES)

# Fraud is one payment in 600. Two fifths of the genuine ones, with a higher weight, give the
# same probabilities in less than half of the time. Without the weight the probabilities would be
# too high: Dal Pozzolo et al. (2015), https://doi.org/10.1109/SSCI.2015.33
GENUINE_KEPT = 0.4

SEED = 42


def thin(days: Days, labels: np.ndarray) -> tuple[pl.DataFrame, np.ndarray, np.ndarray]:
    """All fraud and some of the genuine payments: features, labels and weights."""
    drawn = np.random.default_rng(SEED).random(len(days)) < GENUINE_KEPT
    kept = labels | drawn
    weights = np.where(labels, 1.0, 1 / GENUINE_KEPT)
    return days.keep(kept).rows.select(FEATURES), labels[kept], weights[kept]


def scorecard(
    rows: pl.DataFrame, labels: np.ndarray, weights: np.ndarray, pairs: int = 8
) -> ExplainableBoostingClassifier:
    """An additive model: one curve per feature and tables for the strongest pairs.

    `fraud_ml.export` turns it into the file that the stream reads.
    """
    model = ExplainableBoostingClassifier(
        feature_types=["nominal" if name in NAMES else "continuous" for name in FEATURES],
        interactions=pairs,
        max_bins=256,
        outer_bags=8,
        n_jobs=-2,
        random_state=SEED,
    )
    return model.fit(rows.to_pandas(), labels.astype(int), sample_weight=weights)


def read(card: Scorecard) -> Predict:
    """The probabilities of an exported scorecard, computed as in the stream."""
    return lambda rows: card.probability(card.points(columns(rows)))


def columns(rows: pl.DataFrame) -> dict[str, Any]:
    """The features in the form that `Scorecard.points` takes for many payments at once."""
    names: dict[str, Any] = {name: rows[name].to_list() for name in NAMES}
    return names | {name: _numbers(rows, name) for name in NUMBERS}


def boosted_trees(rows: pl.DataFrame, labels: np.ndarray, weights: np.ndarray) -> Predict:
    """Gradient boosted trees, the model to beat when nobody asks for reasons."""
    return read_trees(_trees(rows, labels, weights))


def second_opinion(
    rows: pl.DataFrame, labels: np.ndarray, weights: np.ndarray, **options: Any
) -> CatBoostClassifier:
    """The boosted trees that the analysts can ask about an alert.

    With `one_hot_max_size` a split asks for one category. By default CatBoost turns categories
    into numbers that also depend on other features, and its reasons would mix them:
    https://catboost.ai/docs/en/concepts/algorithm-main-stages_cat-to-numberic
    """
    return _trees(rows, labels, weights, one_hot_max_size=64, **options)


def read_trees(model: CatBoostClassifier) -> Predict:
    return lambda rows: model.predict_proba(for_trees(rows))[:, 1]


def _trees(
    rows: pl.DataFrame, labels: np.ndarray, weights: np.ndarray, **options: Any
) -> CatBoostClassifier:
    usual = {
        "iterations": 400,
        "learning_rate": 0.08,
        "depth": 6,
        "l2_leaf_reg": 5,
        "cat_features": list(NAMES),
        "random_seed": SEED,
        "thread_count": 8,  # a run repeats exactly only with the same number of threads
        "allow_writing_files": False,
        "verbose": False,
    }
    model = CatBoostClassifier(**usual | options)
    return model.fit(for_trees(rows), labels.astype(int), sample_weight=weights)


def logistic_regression(rows: pl.DataFrame, labels: np.ndarray, weights: np.ndarray) -> Predict:
    """The simplest model: a straight line for the logarithm of each feature."""
    model = make_pipeline(
        make_column_transformer(
            (OneHotEncoder(handle_unknown="ignore"), list(NAMES)),
            remainder=make_pipeline(
                SimpleImputer(strategy="median", add_indicator=True), StandardScaler()
            ),
        ),
        LogisticRegression(max_iter=2000),
    )
    model.fit(_for_lines(rows), labels, logisticregression__sample_weight=weights)
    return lambda rows: model.predict_proba(_for_lines(rows))[:, 1]


def _numbers(rows: pl.DataFrame, name: str) -> np.ndarray:
    return rows[name].cast(pl.Float64).fill_null(float("nan")).to_numpy()


def for_trees(rows: pl.DataFrame) -> Any:
    numbers = pl.col(NUMBERS).cast(pl.Float64).fill_null(float("nan"))
    return rows.select(*NAMES, numbers).to_pandas()


def _for_lines(rows: pl.DataFrame) -> Any:
    return rows.select(*NAMES, pl.col(NUMBERS).log1p()).to_pandas()
