"""Tries the tools that CatBoost has for interpretation, on the second model of this project.

    make tools

It writes reports/catboost.json and answers six questions. What does each tool cost? Do two
tools, or two trainings, name the same reasons? And the same pairs? Does a range around a
prediction hold the true probability? What does it cost to force the direction of a detail? Which
distance finds similar cases? docs/catboost.md explains the answers.

Sources:
  CatBoost, Feature importance, https://catboost.ai/docs/en/concepts/fstr
  CatBoost, Uncertainty, https://catboost.ai/docs/en/references/uncertainty
  Lundberg et al. (2018), Consistent Individualized Feature Attribution for Tree Ensembles,
      https://arxiv.org/abs/1802.03888
  Malinin et al. (2021), Uncertainty in Gradient Boosting via Ensembles, which introduces the
      virtual ensembles, https://arxiv.org/abs/2006.10562
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable
from itertools import combinations
from statistics import median
from typing import Any

import numpy as np
from catboost import CatBoostClassifier, Pool

from fraud_ml import paths
from fraud_ml.costs import CostPolicy
from fraud_ml.evaluate import average_precision
from fraud_ml.files import write_json
from fraud_ml.history import TEST, TRAIN, Days, pick, table
from fraud_ml.labels import review
from fraud_ml.recipes import NAMES, SEED, columns, for_trees, read, read_trees, second_opinion, thin
from fraud_prevention_pipeline.features import MEMORY_DAYS
from fraud_prevention_pipeline.scorecard import Scorecard

THREADS = 4
MANY = 10_000  # payments, where a tool reads many
USUAL = 200  # payments to compare one with
ROUNDS = 5
SEEDS = (1, 2, 3)  # of three more trainings
FIRST = 3  # reasons
PAIRS, JUDGED = 10, 1000  # pairs to compare, and alerts for them
MODELS, CARDS = 8, 0.85  # models for a range, and the part of the cards that each one sees
ENSEMBLES = 10
SHOWN = 60  # alerts with their ranges, for the chart
BANKS = range(11, 17)  # seeds of banks that neither model has seen
CLOSED, OPEN = range(28, 49), range(56, 63)  # days of the closed cases and of the new alerts
SEARCHED = range(CLOSED.start, OPEN.stop)
CLOSEST = 20

# What an expert would expect of each detail: a higher value raises the risk (1) or lowers it (-1).
DIRECTIONS = {
    **dict.fromkeys(("times_usual_amount", "travel_kmh", "payments_1h"), 1),
    **dict.fromkeys(("small_payments_1h", "same_amount_1h"), 1),
    **dict.fromkeys(("shop_days", "device_days", "country_days"), -1),
    **dict.fromkeys(("category_share", "hour_share"), -1),
}
# Two of these expectations are wrong. A shop that the card met ten minutes ago is riskier than a
# new one, because the thief is still at work there. And a payment in a store has no device. That
# is a missing value, CatBoost puts it below all numbers, and a falling direction then makes it
# riskier than a new device: https://catboost.ai/docs/en/concepts/algorithm-missing-values-processing
WRONG = ("shop_days", "device_days")


def tools() -> None:
    rows, policy, card = table(), CostPolicy(), Scorecard.load(paths.SCORECARD)
    training, test = pick(rows, TRAIN), pick(rows, TEST)
    labels = review(training).labels
    model = CatBoostClassifier().load_model(str(paths.SECOND_OPINION))
    alerts = test.keep(policy.alerts(read(card)(test.rows), test.amount))
    write_json(
        paths.REPORTS / "catboost.json",
        {
            "trees": model.tree_count_,
            "alerts": len(alerts),
            "times": times(model, training, test, labels),
            "reasons": reasons(model, alerts, test, training, labels),
            "pairs": pairs(model, alerts),
            "ranges": ranges(card, training, alerts),
            "directions": directions(training, labels, test),
            "similar": similar(model, card, policy),
        },
    )


def times(
    model: CatBoostClassifier, training: Days, test: Days, labels: np.ndarray
) -> dict[str, dict[str, float]]:
    """Milliseconds for one payment and for many. Some tools read the trees or many rows only."""
    chance = np.random.default_rng(SEED)
    some = chance.choice(len(test), MANY, replace=False)
    one, many = _pool(test, some[:1]), _pool(test, some)
    usual = _pool(test, chance.choice(np.flatnonzero(~test.is_fraud), USUAL, replace=False))
    learned = _pool(training, chance.choice(len(training), MANY, replace=False), labels)

    def values(rows: Pool, kind: str = "ShapValues", **how: Any) -> np.ndarray:
        return model.get_feature_importance(rows, type=kind, thread_count=THREADS, **how)

    both: dict[str, Callable[[Pool], Any]] = {
        "predict_proba": lambda rows: model.predict_proba(rows, thread_count=THREADS),
        "ShapValues": values,
        "ShapValues, Exact": lambda rows: values(rows, shap_calc_type="Exact"),
        "ShapValues, Approximate": lambda rows: values(rows, shap_calc_type="Approximate"),
        "ShapValues, reference_data": lambda rows: values(
            rows, reference_data=usual, model_output="Probability"
        ),
        "ShapInteractionValues": lambda rows: values(rows, "ShapInteractionValues"),
        "virtual_ensembles_predict": lambda rows: model.virtual_ensembles_predict(
            rows, prediction_type="TotalUncertainty", thread_count=THREADS
        ),
        "calc_leaf_indexes": lambda rows: model.calc_leaf_indexes(rows, thread_count=THREADS),
    }
    found = {
        name: {"one": _milliseconds(call, one), "many": _milliseconds(call, many)}
        for name, call in both.items()
    }
    whole: dict[str, Callable[[], Any]] = {
        "PredictionValuesChange": lambda: values(many, "PredictionValuesChange"),
        "LossFunctionChange": lambda: values(many, "LossFunctionChange"),
        "SageValues": lambda: values(many, "SageValues"),
        "Interaction": lambda: model.get_feature_importance(type="Interaction"),
        "calc_feature_statistics": lambda: model.calc_feature_statistics(
            many, feature="amount", plot=False, thread_count=THREADS
        ),
        "get_object_importance": lambda: model.get_object_importance(
            one, learned, thread_count=THREADS
        ),
    }
    return found | {name: {"many": _milliseconds(call)} for name, call in whole.items()}


def reasons(
    model: CatBoostClassifier, alerts: Days, test: Days, training: Days, labels: np.ndarray
) -> dict[str, Any]:
    """How often two explanations of an alert begin with the same reason.

    The other trainings differ from the model in their random numbers alone.
    """
    chance = np.random.default_rng(SEED)
    rows = _pool(alerts)
    usual = _pool(test, chance.choice(np.flatnonzero(~test.is_fraud), USUAL, replace=False))

    def shap(one: CatBoostClassifier, **how: Any) -> np.ndarray:
        return one.get_feature_importance(rows, type="ShapValues", thread_count=THREADS, **how)

    regular = shap(model)
    raw = model.predict(rows, prediction_type="RawFormulaVal")
    others = [
        shap(second_opinion(*thin(training, labels), random_seed=seed))[:, :-1] for seed in SEEDS
    ]
    between = [_alike(*two) for two in combinations([regular[:, :-1], *others], 2)]
    return {
        "largest_error_of_the_sum": float(np.abs(regular.sum(axis=1) - raw).max()),
        "exact": _alike(regular[:, :-1], shap(model, shap_calc_type="Exact")[:, :-1]),
        "approximate": _alike(regular[:, :-1], shap(model, shap_calc_type="Approximate")[:, :-1]),
        "usual_payments": _alike(regular[:, :-1], shap(model, reference_data=usual)[:, :-1]),
        "another_training": {
            name: round(float(np.mean([each[name] for each in between])), 4) for name in between[0]
        },
    }


def _alike(one: np.ndarray, other: np.ndarray) -> dict[str, float]:
    """The part of the alerts with the same strongest reason, and of the first three in common."""
    first, second = (np.argsort(-each, axis=1)[:, :FIRST] for each in (one, other))
    shared = [len({*a} & {*b}) / FIRST for a, b in zip(first, second, strict=True)]
    return {
        "first": round(float((first[:, 0] == second[:, 0]).mean()), 4),
        "first_three": round(float(np.mean(shared)), 4),
    }


def pairs(model: CatBoostClassifier, alerts: Days) -> dict[str, Any]:
    """The strongest pairs of details, by the trees alone and by what they do to the alerts.

    `never_by_trees` has the details that `Interaction` leaves out. Version 1.2.10 does so with
    every name that has splits of its own (`CalcFeatureInteraction` in calc_fstr.cpp knows numbers
    and target statistics only), and it gives no warning.
    """
    names = model.feature_names_
    found = model.get_feature_importance(type="Interaction")
    some = np.random.default_rng(SEED).choice(len(alerts), min(JUDGED, len(alerts)), replace=False)
    values = model.get_feature_importance(
        _pool(alerts, some), type="ShapInteractionValues", thread_count=THREADS
    )
    one, other = np.triu_indices(len(names), k=1)
    strongest = np.argsort(-np.abs(values[:, one, other]).mean(axis=0))
    by_trees = [(int(first), int(second)) for first, second, _ in found[:PAIRS]]
    by_alerts = [(int(one[place]), int(other[place])) for place in strongest[:PAIRS]]
    listed = {names[int(place)] for pair in found for place in pair[:2]}
    return {
        "never_by_trees": [name for name in names if name not in listed],
        "by_trees": [[names[place] for place in pair] for pair in by_trees],
        "by_alerts": [[names[place] for place in pair] for pair in by_alerts],
        "in_common": len({frozenset(pair) for pair in by_trees} & {*map(frozenset, by_alerts)}),
    }


def ranges(card: Scorecard, training: Days, alerts: Days) -> dict[str, Any]:
    """How often a range holds the true probability of an alert.

    Nobody knows the true probability of a real payment. So the scorecard plays the truth here:
    each training payment becomes fraud with the probability that the scorecard gives it, and
    the trees learn from these labels.
    """
    chance = np.random.default_rng(SEED)
    drawn = chance.random(len(training)) < read(card)(training.rows)
    truth, rows = read(card)(alerts.rows), _pool(alerts)

    def virtual(**options: Any) -> np.ndarray:
        model = second_opinion(*thin(training, drawn), **options)
        raw = model.virtual_ensembles_predict(
            rows, prediction_type="VirtEnsembles", virtual_ensembles_count=ENSEMBLES
        )[:, :, 0]
        return 1 / (1 + np.exp(-raw))

    def one_of_eight(seed: int) -> np.ndarray:
        cards = training.rows["card"].to_numpy()
        seen = (chance.random(cards.max() + 1) < CARDS)[cards]
        part = training.keep(seen)
        return read_trees(second_opinion(*thin(part, drawn[seen]), random_seed=seed))(alerts.rows)

    found = {
        "virtual_ensembles": virtual(),
        "virtual_ensembles_with_posterior_sampling": virtual(posterior_sampling=True),
        "eight_models": np.column_stack([one_of_eight(seed) for seed in range(MODELS)]),
    }
    some = np.argsort(truth)[np.linspace(0, len(truth) - 1, SHOWN).astype(int)]
    return {
        name: {
            "holds_the_truth": round(float(((low <= truth) & (truth <= high)).mean()), 4),
            "median_width": round(float(np.median(high - low)), 4),
            "examples": [[round(float(end[one]), 4) for end in (low, truth, high)] for one in some],
        }
        for name, each in found.items()
        for low, high in [(each.min(axis=1), each.max(axis=1))]
    }


def directions(training: Days, labels: np.ndarray, test: Days) -> dict[str, Any]:
    """The average precision on the test days, by the directions that are forced."""
    rows = thin(training, labels)

    def precision(forced: dict[str, int]) -> float:
        options = {"monotone_constraints": forced} if forced else {}
        probability = read_trees(second_opinion(*rows, **options))(test.rows)
        return round(float(average_precision(test.is_fraud, probability)[0]), 4)

    right = {name: way for name, way in DIRECTIONS.items() if name not in WRONG}
    return {
        "none": precision({}),
        "all": precision(DIRECTIONS),
        "all_but_the_wrong_ones": precision(right),
        "alone": {name: precision({name: way}) for name, way in DIRECTIONS.items()},
    }


def similar(
    model: CatBoostClassifier, card: Scorecard, policy: CostPolicy, seeds: Iterable[int] = BANKS
) -> dict[str, float]:
    """The squared error of the share of fraud among the twenty closest cases, per distance.

    At each bank the alerts of a week look for neighbors among those that are closed by then: at
    least a week old, and on other cards. Two alerts are close if they get about the same points,
    or if they end in the same leaves of the trees. Returns the medians of the banks.
    """
    errors: dict[str, list[float]] = {}
    for seed in seeds:
        days = pick(table(OPEN.stop, CLOSED.start - int(MEMORY_DAYS), seed=seed), SEARCHED)
        alerts = days.keep(policy.alerts(read(card)(days.rows), days.amount))
        day, cards = (alerts.rows[name].to_numpy() for name in ("day", "card"))
        new, old = np.isin(day, OPEN), np.isin(day, CLOSED)
        known = alerts.reported(by_day=OPEN.start)[old]
        truth, same_card = alerts.is_fraud[new], cards[new][:, None] == cards[old]
        leaves = model.calc_leaf_indexes(_pool(alerts))
        distances = {
            "points_of_the_scorecard": _apart(
                card.by_feature(card.points(columns(alerts.rows))), new, old
            ),
            "shap_values_of_the_trees": _apart(
                model.get_feature_importance(_pool(alerts), type="ShapValues")[:, :-1], new, old
            ),
            "leaves_of_the_trees": np.array(
                [(leaves[old] != one).mean(axis=1) for one in leaves[new]]
            ),
        }
        found = {"score": read(card)(alerts.rows)[new]}
        for name, distance in distances.items():
            closest = np.argsort(np.where(same_card, np.inf, distance), axis=1, kind="stable")
            found[name] = known[closest[:, :CLOSEST]].mean(axis=1)
        for name, share in found.items():
            errors.setdefault(name, []).append(float(np.mean((share - truth) ** 2)))
    return {name: round(median(each), 4) for name, each in errors.items()}


def _apart(places: np.ndarray, new: np.ndarray, old: np.ndarray) -> np.ndarray:
    return np.linalg.norm(places[new][:, None] - places[old], axis=2)


def _pool(days: Days, some: np.ndarray | None = None, labels: np.ndarray | None = None) -> Pool:
    frame, labels = for_trees(days.rows), days.is_fraud if labels is None else labels
    if some is not None:
        frame, labels = frame.iloc[some], labels[some]
    return Pool(frame, labels.astype(int), cat_features=list(NAMES))


def _milliseconds(call: Callable[..., Any], *given: Any) -> float:
    """The median of some calls. The first one pays for what the model prepares and is left out."""
    call(*given)
    spent = []
    for _ in range(ROUNDS):
        began = time.perf_counter()
        call(*given)
        spent.append(time.perf_counter() - began)
    return round(1000 * median(spent), 2)
