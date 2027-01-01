"""The usual values of the reference, as the pages and the later blocks need them."""

from typing import Any

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.explanations import NAMES as LABELS
from fraud_prevention_pipeline.features import CATEGORIES, CHANNELS, FEATURES
from fraud_prevention_pipeline.monitoring import EXTREME, per_theft
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import BINS, MISSING, SCORE, places

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

NAMES = {"channel": list(CHANNELS), "category": list(CATEGORIES)}


@transformer
def describe_reference(payments: pd.DataFrame, limits: pd.DataFrame, *args, **kwargs) -> dict:
    """Counts per day, shares per bar of a chart, and the points that the scorecard gives.

    `points` are means over all payments. `fraud_points` are means over the reported thefts,
    with the standard deviation that tells whether a later difference is more than chance.
    `of_test` is false for a week that stands in for the days of the test.
    """
    card = current()
    online = payments.channel == "online"
    totals, fraud = np.zeros(len(FEATURES)), []
    binned: dict[str, list[np.ndarray]] = {name: [] for name in FEATURES}
    for _, rows in payments.groupby("day"):
        columns = {name: rows[name].to_numpy() for name in FEATURES}
        points = card.by_feature(card.points(columns))
        totals += points.sum(axis=0)
        known = rows.is_reported.to_numpy()
        fraud.append(per_theft(points[known], rows[known]))
        for number, name in enumerate(FEATURES):
            place, size = places(rows[name], name, NAMES.get(name))
            binned[name].append(np.bincount(place, points[:, number], minlength=size))
    reported = np.concatenate(fraud)
    shares = {}
    for name in [*FEATURES, SCORE]:
        place, size = places(payments[name], name, NAMES.get(name))
        count = np.bincount(place, minlength=size)
        shares[name] = {"usual": (count / len(payments)).round(5).tolist()}
        if name in binned:
            mean = np.sum(binned[name], axis=0) / np.maximum(count, 1)
            shares[name]["points"] = mean.round(3).tolist()
    per_day = payments.groupby("day").size()
    tested = (pd.Timestamp(card.tested_on[side]) for side in ("first_day", "last_day"))
    return {
        "days": len(per_day),
        "of_test": bool(payments.day.between(*tested).all()),
        "payments": len(payments),
        "payments_per_day": float(per_day.mean()),
        "alerts_per_payment": float(payments.is_alert.mean()),
        "review_cost": card.review_cost,
        "without_device": float(payments.device_days[online].isna().mean()),
        "largest_amount": float(payments.amount.quantile(EXTREME)),
        "edges": BINS,
        "labels": LABELS,
        "names": NAMES,
        "with_missing": MISSING,
        "shares": shares,
        "points": dict(zip(FEATURES, (totals / len(payments)).round(4).tolist(), strict=True)),
        "thefts": len(reported),
        "fraud_points": {
            name: {"mean": float(mean), "deviation": float(deviation)}
            for name, mean, deviation in zip(
                FEATURES, reported.mean(axis=0), reported.std(axis=0), strict=True
            )
        },
        "limits": limits.set_index("subject").to_dict("index"),
    }


@test
def describes_every_feature(facts: dict[str, Any], *args) -> None:
    lacking = {*FEATURES, SCORE} - set(facts["shares"])
    assert not lacking, f"No description of {lacking}"


@test
def has_shares_that_add_up(facts: dict[str, Any], *args) -> None:
    sums = {name: sum(one["usual"]) for name, one in facts["shares"].items()}
    wrong = {name: total for name, total in sums.items() if abs(total - 1) > 0.001}
    assert not wrong, f"Shares that do not add up to 1: {wrong}"
