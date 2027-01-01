"""What boosted trees say about each alert, and why.

CatBoost computes the SHAP values of its trees exactly: Lundberg et al. (2020), From local
explanations to global understanding with explainable AI for trees,
https://doi.org/10.1038/s42256-019-0138-9
"""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.second_opinion import table, trees
from fraud_prevention_pipeline.stores import as_json

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def ask_second_opinion(alerts: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """The probability and the points of each detail (log-odds). `gap` is for the test below."""
    payments = table({name: alerts[name] for name in FEATURES})
    probability = trees().predict_proba(payments)[:, 1]
    values = trees().get_feature_importance(payments, type="ShapValues")
    found = [
        {
            "probability": round(float(chance), 6),
            "base": round(float(row[-1]), 4),
            "points": dict(zip(trees().feature_names_, row[:-1].round(3).tolist(), strict=True)),
        }
        for chance, row in zip(probability, values, strict=True)
    ]
    return pd.DataFrame(
        {
            "payment_id": alerts.payment_id,
            "second_opinion": map(as_json, found),
            "gap": np.abs(1 / (1 + np.exp(-values.sum(axis=1))) - probability),
        }
    )


@test
def points_sum_to_the_score(answers: pd.DataFrame, *args) -> None:
    wrong = answers[answers.gap > 1e-4]
    some = wrong.payment_id.head(3).tolist()
    assert wrong.empty, f"The points of {len(wrong)} alerts miss the score, such as {some}"
