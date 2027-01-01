"""Fits an isolation forest, which finds payments that are rare among all others.

Source: Liu, Ting and Zhou (2012), Isolation-Based Anomaly Detection,
https://doi.org/10.1145/2133360.2133363. They use 100 trees on 256 payments each. Two such
forests with other random numbers share 60% of their labels here, and two with 1,000 trees 87%
(the medians of six simulated banks, benchmarks/cases.py).
"""

from typing import Any

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.usual import (
    LABELLED,
    NAMES,
    NUMBERS,
    RANKS,
    Usual,
    forest_arrays,
    inputs,
    steps_of,
)

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

TREES, PAYMENTS_PER_TREE = 1000, 256


@transformer
def fit_usual(payments: pd.DataFrame, *args, **kwargs) -> dict[str, Any]:
    """The forest as a file for `usual.Usual`, with the distribution of every detail."""
    rows = payments[payments.is_sampled]
    columns = {name: rows[name].to_numpy() for name in FEATURES}
    shares = {name: rows[name].value_counts(normalize=True).to_dict() for name in NAMES}
    table = inputs(columns, shares)
    forest = IsolationForest(
        n_estimators=TREES, max_samples=min(PAYMENTS_PER_TREE, len(table)), random_state=0
    ).fit(table)
    scores = -forest.score_samples(table)
    arrays = forest_arrays(forest) | {
        "limit": np.quantile(scores, 1 - LABELLED),
        "scores": np.quantile(scores, RANKS),
        "usual": np.array([np.nanmedian(columns[name]) for name in NUMBERS]),
    }
    for name in NUMBERS:
        arrays[f"{name}_values"], arrays[f"{name}_up_to"] = steps_of(columns[name])
    for name in NAMES:
        arrays[f"{name}_names"] = np.array(list(shares[name]))
        arrays[f"{name}_shares"] = np.array(list(shares[name].values()))
    usual = Usual(arrays)
    some = slice(None, None, len(rows) // 200 or 1)
    again = usual.score({name: column[some] for name, column in columns.items()})
    return {
        "file": usual.file(),
        "payments": len(rows),
        "labelled": float((scores > usual.limit).mean()),
        "largest_difference": float(np.abs(again - scores[some]).max()),
    }


@test
def labels_few_payments(fitted: dict, *args) -> None:
    share = fitted["labelled"]
    expected = f"{share:.3%} of the payments got the label in place of {LABELLED:.1%}"
    assert 0.5 <= share / LABELLED <= 1.1, expected


@test
def scores_as_the_library_does(fitted: dict, *args) -> None:
    difference = fitted["largest_difference"]
    assert difference < 1e-6, f"The arrays and scikit-learn differ by {difference:.1e}"
