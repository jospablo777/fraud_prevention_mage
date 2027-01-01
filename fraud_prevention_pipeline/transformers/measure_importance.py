"""How much each detail matters, measured in seven ways on two models.

The ways answer different questions, so they can disagree. A detail that all of them put in
about the same place is important for sure. Covert, Lundberg and Lee (2021), Explaining by
Removing, sort such methods, https://arxiv.org/abs/2011.14878

  points      mean size of the points that the scorecard gives, over all payments
  on_alerts   the same over the alerts
  lost        the average precision that the scorecard loses if the detail comes from another
              payment: Breiman (2001), Random Forests, https://doi.org/10.1023/A:1010933404324
  shap        mean size of the SHAP values of the second opinion
  change      PredictionValuesChange, how much its predictions change with the detail
  loss        LossFunctionChange, how much worse it would be without the detail
  sage        SageValues: Covert, Lundberg and Lee (2020), Understanding Global Feature
              Contributions With Additive Importance Measures, https://arxiv.org/abs/2004.00668

CatBoost describes its four at https://catboost.ai/docs/en/concepts/fstr
"""

import numpy as np
import pandas as pd
from catboost import Pool
from sklearn.metrics import average_precision_score

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.second_opinion import table, trees

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

ROUNDS = 3
ALERTS = 1000  # for the pairs, which need the most time
SHOWN = 250
CLOSE = 4  # places. Seven lists of 17 details that differ by more say different things.


@transformer
def measure_importance(payments: pd.DataFrame, *args, **kwargs) -> dict:
    """The size of each detail by each way, its places in the seven lists, and the pairs."""
    chance = np.random.default_rng(0)
    columns = {name: payments[name].to_numpy() for name in FEATURES}
    weight, fraud = payments.weight.to_numpy(), payments.is_reported.to_numpy()
    alert = payments.is_alert.to_numpy()
    card, names = current(), trees().feature_names_
    points = np.abs(card.by_feature(card.points(columns)))
    precision = _precision(card, columns, fraud, weight)
    rows = table(columns, fraud.astype(int))
    rows.set_weight(weight)
    shap = np.abs(trees().get_feature_importance(rows, type="ShapValues")[:, :-1])

    def shuffled(name: str) -> float:
        """The precision if each payment gets this detail from another one."""
        others = [
            columns | {name: chance.choice(columns[name], len(weight), p=weight / weight.sum())}
            for _ in range(ROUNDS)
        ]
        return float(np.mean([_precision(card, one, fraud, weight) for one in others]))

    found = {
        "points": dict(zip(FEATURES, np.average(points, axis=0, weights=weight), strict=True)),
        "on_alerts": dict(zip(FEATURES, points[alert].mean(axis=0), strict=True)),
        "lost": {name: precision - shuffled(name) for name in FEATURES},
        "shap": dict(zip(names, np.average(shap, axis=0, weights=weight), strict=True)),
        "change": _of_trees("PredictionValuesChange", rows),
        "loss": _of_trees("LossFunctionChange", rows),
        "sage": _of_trees("SageValues", rows),
    }
    places = {
        way: {
            name: place
            for place, name in enumerate(sorted(sizes, key=sizes.__getitem__, reverse=True), 1)
        }
        for way, sizes in found.items()
    }
    some = chance.choice(np.flatnonzero(alert), min(ALERTS, int(alert.sum())), replace=False)
    return {
        "importance": {
            "average_precision": round(precision, 4),
            "by_chance": round(float(np.average(fraud, weights=weight)), 4),
            "details": {
                name: {
                    "sizes": {way: round(float(found[way][name]), 5) for way in found},
                    "places": (mine := {way: places[way][name] for way in found}),
                    "agree": max(mine.values()) - min(mine.values()) <= CLOSE,
                }
                for name in FEATURES
            },
            "pairs": _pairs(card, payments.iloc[some]),
        },
        "sample": _sample(card, payments.iloc[np.sort(some[:SHOWN])], payments),
    }


def _precision(card, columns: dict, fraud: np.ndarray, weight: np.ndarray) -> float:
    probability = card.probability(card.points(columns))
    return float(average_precision_score(fraud, probability, sample_weight=weight))


def _of_trees(way: str, rows: Pool) -> dict[str, float]:
    sizes = trees().get_feature_importance(rows, type=way)
    return dict(zip(trees().feature_names_, sizes, strict=True))


def _pairs(card, alerts: pd.DataFrame) -> dict[str, list[dict]]:
    """The pairs of details that count together, for alerts.

    The scorecard has eight tables for pairs. CatBoost finds pairs in its trees and measures
    them with SHAP interaction values, half of which stand on each side of the diagonal.
    """
    columns = {name: alerts[name].to_numpy() for name in FEATURES}
    size = np.abs(card.points(columns)).mean(axis=0)
    own = [
        {"features": [axis.feature for axis in term.axes], "size": round(float(one), 4)}
        for term, one in zip(card.terms, size, strict=True)
        if len(term.axes) == 2
    ]
    names = trees().feature_names_
    values = trees().get_feature_importance(table(columns), type="ShapInteractionValues")
    both = 2 * np.abs(values[:, :-1, :-1]).mean(axis=0)
    first, second = np.triu_indices(len(names), k=1)
    strongest = np.argsort(-both[first, second])[: len(own)]
    return {
        "scorecard": sorted(own, key=lambda one: -one["size"]),
        "second_opinion": [
            {
                "features": [names[first[one]], names[second[one]]],
                "size": round(float(both[first[one], second[one]]), 4),
            }
            for one in strongest
        ],
    }


def _sample(card, alerts: pd.DataFrame, payments: pd.DataFrame) -> dict:
    """Points of some alerts, and how high each of their values is among all payments."""
    points = card.by_feature(card.points({name: alerts[name].to_numpy() for name in FEATURES}))
    usual = payments[payments.is_sampled]
    places = {}
    for name in FEATURES:
        if name in ("channel", "category"):
            places[name] = alerts[name].tolist()
            continue
        known = np.sort(usual[name].dropna().to_numpy())
        middle = (
            np.searchsorted(known, alerts[name], side="left")
            + np.searchsorted(known, alerts[name], side="right")
        ) / (2 * max(len(known), 1))
        places[name] = [
            None if pd.isna(value) else round(float(place), 2)
            for value, place in zip(alerts[name], middle, strict=True)
        ]
    return {
        "payment_id": alerts.payment_id.tolist(),
        "is_fraud": alerts.is_reported.tolist(),
        "points": dict(zip(FEATURES, points.round(2).T.tolist(), strict=True)),
        "places": places,
    }


@test
def measures_every_detail(found: dict, *args) -> None:
    wrong = [
        name
        for name, one in found["importance"]["details"].items()
        if not np.isfinite(list(one["sizes"].values())).all()
    ]
    assert not wrong, f"No size for {wrong}"


@test
def ranks_fraud_better_than_chance(found: dict, *args) -> None:
    """Chance has the share of fraud as its average precision. Mixed-up columns come near it."""
    one = found["importance"]
    precision, chance = one["average_precision"], one["by_chance"]
    assert precision > chance, f"Average precision {precision}, and {chance} by chance"
