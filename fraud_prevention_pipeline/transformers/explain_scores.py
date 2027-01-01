"""Measures how far the scores of a day moved, and by the points which features moved them."""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.monitoring import measured
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import SCORE, places

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

MOST_ALERTS, FEWEST_ALERTS = 2.0, 0.4  # times the usual share of the payments


@transformer
def explain_scores(payments: pd.DataFrame, facts: dict, *args, **kwargs) -> pd.DataFrame:
    """Alerts, the cost of a review, mean points per feature, and the bars of each chart."""
    card, usual = current(), facts["alerts_per_payment"]
    rows = []
    for day, paid in payments.groupby("day"):
        rows += [
            {
                "day": day,
                "monitor": "score",
                "subject": "alerts",
                "value": paid.is_alert.mean(),
                "usual": usual,
                "low": FEWEST_ALERTS * usual,
                "high": MOST_ALERTS * usual,
                "detail": {"alerts": int(paid.is_alert.sum()), "payments": len(paid)},
            },
            {
                "day": day,
                "monitor": "score",
                "subject": "review_cost",
                "value": paid.review_cost.median(),
                "usual": facts["review_cost"],
            },
        ]
        columns = {name: paid[name].to_numpy() for name in FEATURES}
        points = card.by_feature(card.points(columns)).mean(axis=0)
        rows += [
            {
                "day": day,
                "monitor": "points",
                "subject": name,
                "value": mean,
                "usual": facts["points"][name],
            }
            for name, mean in zip(FEATURES, points, strict=True)
        ]
        for name in [*FEATURES, SCORE]:
            place, size = places(paid[name], name, facts["names"].get(name))
            shares = np.bincount(place, minlength=size) / len(paid)
            rows.append(
                {
                    "day": day,
                    "monitor": "shares",
                    "subject": name,
                    "detail": {"now": shares.round(5).tolist()},
                }
            )
    return measured(rows)


@test
def has_shares_that_add_up(measures: pd.DataFrame, *args) -> None:
    shares = measures[measures.monitor == "shares"].set_index("subject").detail
    sums = shares.map(lambda detail: sum(detail["now"]))
    wrong = sums[(sums - 1).abs() > 0.001]
    assert wrong.empty, f"Shares that do not add up to 1: {wrong.to_dict()}"
