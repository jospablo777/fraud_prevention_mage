"""How the risk changes with each detail: in the counts, and in both models.

The scorecard is a sum, so its mean points per range are its effect. The trees are no sum. Their
effect is measured by moving a payment within a narrow range only, because a far move makes
payments that do not exist: Apley and Zhu (2020), Visualizing the Effects of Predictor Variables
in Black Box Supervised Learning Models, https://doi.org/10.1111/rssb.12377
"""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.features import CATEGORIES, CHANNELS, FEATURES
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.second_opinion import table, trees
from fraud_prevention_pipeline.stores import BINS, MISSING, places

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

NAMES = {"channel": list(CHANNELS), "category": list(CATEGORIES)}


@transformer
def describe_effects(payments: pd.DataFrame, *args, **kwargs) -> dict:
    """Per range of a detail: payments, reported fraud, and the log-odds that it is worth.

    Both effects are relative to the payments that have a value. Without a device, the trees
    give the points to the channel and the scorecard to the device. These payments are the same
    ones, so only a comparison among the others says if the models see the same.
    """
    columns = {name: payments[name].to_numpy() for name in FEATURES}
    weight, fraud = payments.weight.to_numpy(), payments.is_reported.to_numpy()
    card = current()
    points = card.by_feature(card.points(columns))
    shap = trees().get_feature_importance(table(columns), type="ShapValues")[:, :-1]
    details = {}
    for number, name in enumerate(FEATURES):
        place, size = places(payments[name], name, NAMES.get(name))
        count = np.bincount(place, weight, minlength=size)
        with_value = count > 0
        if name in MISSING:
            with_value[0] = False
        own = _means(points[:, number], place, weight, size)
        if name in NAMES:
            second = _means(shap[:, trees().feature_names_.index(name)], place, weight, size)
        else:
            second = _accumulated(columns, name, place, weight, size)
        details[name] = {
            "payments": count.round().astype(int).tolist(),
            "fraud": np.bincount(place[fraud], minlength=size).tolist(),
            "scorecard": _relative(own, count, with_value, count > 0),
            "second_opinion": _relative(second, count, with_value, with_value),
        }
    return {
        "effects": {
            "edges": {name: BINS[name] for name in FEATURES if name in BINS},
            "names": NAMES,
            "with_missing": MISSING,
            "details": details,
        }
    }


def _means(values: np.ndarray, place: np.ndarray, weight: np.ndarray, size: int) -> np.ndarray:
    sums = np.bincount(place, weight * values, minlength=size)
    return sums / np.maximum(np.bincount(place, weight, minlength=size), 1e-9)


def _relative(
    effect: np.ndarray, count: np.ndarray, with_value: np.ndarray, shown: np.ndarray
) -> list[float | None]:
    middle = np.average(effect[with_value], weights=count[with_value])
    return [
        round(float(one - middle), 3) if show else None
        for one, show in zip(effect, shown, strict=True)
    ]


def _accumulated(
    columns: dict, name: str, place: np.ndarray, weight: np.ndarray, size: int
) -> np.ndarray:
    """Accumulated local effects of the trees, for the payments in each range.

    Each payment moves to both edges of its range, and those beside an edge step over it. All
    steps add up from the lowest range to the highest one. To the sum at the lower edge of a
    range comes the mean distance of its payments from this edge. It is no half of the range,
    because many payments can have one value, such as 0 days for a new shop. The first and the
    last range end at the smallest and the largest value.
    """
    values, offset = columns[name], int(name in MISSING)
    known = ~np.isnan(values)
    rows = {one: column[known] for one, column in columns.items()}
    ranges, weights = place[known] - offset, weight[known]
    low, high = values[known].min(), values[known].max()
    edges = np.concatenate([[low], BINS[name], [high]]).clip(low, high)
    before = np.nextafter(edges, -np.inf).clip(low)  # An edge belongs to the range above it.
    lower = _log_odds(rows | {name: edges[ranges]})
    across = _log_odds(rows | {name: before[ranges + 1]}) - lower
    within = _means(across, ranges, weights, size - offset)
    inside = _means(_log_odds(rows) - lower, ranges, weights, size - offset)
    over = np.zeros(size - offset)
    for edge in range(1, size - offset):
        near = np.isin(ranges, (edge - 1, edge))
        if near.any():
            part = {one: column[near] for one, column in rows.items()}
            above = _log_odds(part | {name: np.full(near.sum(), edges[edge])})
            below = _log_odds(part | {name: np.full(near.sum(), before[edge])})
            over[edge] = np.average(above - below, weights=weights[near])
    effect = np.cumsum(over) + np.cumsum(within) - within + inside
    return np.concatenate([np.zeros(offset), effect])


def _log_odds(rows: dict) -> np.ndarray:
    return trees().predict(table(rows), prediction_type="RawFormulaVal")


@test
def describes_every_detail(found: dict, *args) -> None:
    missing = set(FEATURES) - set(found["effects"]["details"])
    assert not missing, f"No effect for {sorted(missing)}"
