"""Finds the closed cases that got their score for the same reasons.

Two cases are similar if each detail gave them about the same points. On 42 simulated days this
distance found cases with the same outcome more often than one between the details themselves.
Weerts, van Ipenburg and Pechenizkiy (2019), Case-Based Reasoning for Assisting Domain Experts in
Processing Fraud Alerts of Black-Box Machine Learning Models, also compare explanations and need
about 20 neighbours until these say more than the score, https://arxiv.org/abs/1907.03334
"""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import as_json

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

COUNTED, SHOWN = 20, 5
FEWEST = 100  # closed cases. With fewer, the closest twenty would not be similar.
AT_ONCE = 500


@transformer
def find_similar(alerts: pd.DataFrame, closed: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """Counts the outcomes of the twenty closest cases and names five of them.

    The closest case with the other outcome comes along, because examples convince people also
    when they all point the wrong way. Cases of the same card do not count: the payments of one
    theft have one outcome.
    """
    if len(closed) < FEWEST:
        return pd.DataFrame({"payment_id": alerts.payment_id, "similar_cases": None})
    place, others = _points(alerts), _points(closed)
    cards, fraud = closed.card_id.to_numpy(), closed.is_fraud.to_numpy()
    found = []
    for start in range(0, len(alerts), AT_ONCE):
        part = place[start : start + AT_ONCE]
        squares = (part**2).sum(axis=1)[:, None] + (others**2).sum(axis=1) - 2 * part @ others.T
        distances = np.sqrt(np.maximum(squares, 0))
        same_card = alerts.card_id.to_numpy()[start : start + AT_ONCE, None] == cards
        distances[same_card] = np.inf
        for row in distances:
            order = np.argsort(row, kind="stable")[: int(np.isfinite(row).sum())]
            closest, main = order[:COUNTED], fraud[order[:COUNTED]].mean() >= 0.5
            exception = order[fraud[order] != main][:1]
            found.append(
                {
                    "count": len(closest),
                    "fraud": int(fraud[closest].sum()),
                    "probability": round(float(closed.probability.iloc[closest].mean()), 4),
                    "closest": [_case(closed, one, row) for one in closest[:SHOWN]],
                    "exception": [_case(closed, one, row) for one in exception],
                }
            )
    return pd.DataFrame({"payment_id": alerts.payment_id, "similar_cases": map(as_json, found)})


def _points(rows: pd.DataFrame) -> np.ndarray:
    card = current()
    return card.by_feature(card.points({name: rows[name].to_numpy() for name in FEATURES}))


def _case(closed: pd.DataFrame, place: int, distances: np.ndarray) -> dict:
    return {
        "payment_id": closed.payment_id.iloc[place],
        "is_fraud": bool(closed.is_fraud.iloc[place]),
        "told_by": closed.told_by.iloc[place],
        "distance": round(float(distances[place]), 3),
    }


@test
def answers_for_every_alert(similar: pd.DataFrame, *args) -> None:
    missing = int(similar.similar_cases.isna().sum())
    assert missing in (0, len(similar)), f"{missing} of {len(similar)} alerts have no answer"
