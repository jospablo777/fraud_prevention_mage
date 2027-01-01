"""The second model: boosted trees that an analyst can ask about an alert.

`fraud_ml.checks` trains them on the payments of the scorecard. They never raise an alert. Only
the service `case-analysis` has the library that reads them.

Source: Prokhorenkova et al. (2018), CatBoost: unbiased boosting with categorical features,
https://arxiv.org/abs/1706.09516
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from functools import cache
from typing import Any

import numpy as np
import pandas as pd
from catboost import CatBoostClassifier, Pool

from fraud_prevention_pipeline.scorecard import MODELS, current
from fraud_prevention_pipeline.stores import NUMBERS, TEXTS


@cache
def trees() -> CatBoostClassifier:
    """Read once per process. Raises an error if they belong to another scorecard."""
    model = CatBoostClassifier()
    model.load_model(MODELS / "second_opinion.cbm")
    if (version := model.get_metadata()["version"]) != current().version:
        raise ValueError(f"Trees of the scorecard {version}, but it is {current().version}")
    return model


def table(payments: Mapping[str, Sequence[Any]], labels: np.ndarray | None = None) -> Pool:
    """Payments in the order of columns that the trees expect."""
    columns = {name: np.array(payments[name], dtype=object) for name in TEXTS}
    columns |= {name: np.array(payments[name], dtype=np.float64) for name in NUMBERS}
    frame = pd.DataFrame(columns)[trees().feature_names_]
    return Pool(frame, labels, cat_features=list(TEXTS))
