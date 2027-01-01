"""Two checks of a score: the versions behind the scorecard, and a second model.

The scorecard decides alone. An analyst who doubts a score sees beside it how many of its eight
versions give the same level, and whether boosted trees agree. This module writes both files and
measures on the test days what their answers are worth.

Sources:
  Marx et al. (2020), Predictive Multiplicity in Classification, on models of equal quality that
      disagree about single cases, https://arxiv.org/abs/1909.06677
  Sharchilev et al. (2018), Finding Influential Training Samples for Gradient Boosted Decision
      Trees, the method behind CatBoost's object importance, https://arxiv.org/abs/1802.06640
"""

from __future__ import annotations

import io
from collections.abc import Iterable, Mapping
from typing import Any

import numpy as np
from catboost import CatBoostClassifier, Pool
from interpret.glassbox import ExplainableBoostingClassifier

from fraud_ml import paths
from fraud_ml.costs import CostPolicy
from fraud_ml.evaluate import average_precision, evaluate
from fraud_ml.export import versions
from fraud_ml.files import write_bytes, write_json
from fraud_ml.history import TEST, Days
from fraud_ml.recipes import NAMES, columns, for_trees, read_trees, second_opinion, thin
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.risk import LEVELS, level_numbers
from fraud_prevention_pipeline.scorecard import Scorecard, Versions

DOUBTED = 0.005  # a genuine payment with a higher probability can pull the model the wrong way
MOST_JUDGED = 6000
FIRST = (20, 50, 100, 200)
EXAMPLES = 12


def write_checks(
    model: ExplainableBoostingClassifier,
    card: Scorecard,
    labels: np.ndarray,
    training: Days,
    validation: Days,
    test: Days,
    policy: CostPolicy,
) -> dict[str, Any]:
    """Writes the versions, the trees and their facts. Returns the facts."""
    arrays = versions(model, card.version)
    write_bytes(paths.VERSIONS, packed(arrays))
    trees = second_opinion(*thin(training, labels))
    name_version(trees, card.version)
    trees.save_model(paths.SECOND_OPINION)

    values = columns(test.rows)
    probability = card.probability(card.points(values))
    each = Versions(card, arrays).probability(values)
    second = read_trees(trees)(test.rows)
    alerts = policy.alerts(probability, test.amount)
    given = level_numbers(probability)
    agree = (level_numbers(each) == given[:, None]).sum(axis=1)
    facts = {
        "version": card.version,
        "test_days": [TEST.start, TEST.stop - 1],
        "second_opinion": {
            "test": evaluate(
                test.is_fraud,
                test.amount,
                second,
                policy.alerts(second, test.amount),
                policy,
                test.rows["card"].to_numpy(),
            ),
            "alerts": by_answer(test, probability, alerts, level_numbers(second), range(3)),
        },
        "versions": {
            "average_precision": [
                round(float(average_precision(test.is_fraud, one)[0]), 4) for one in each.T
            ],
            "alerts": by_answer(test, probability, alerts, agree, range(each.shape[1] + 1)),
        },
        "influence": influence(training, labels, validation),
    }
    write_json(paths.CHECKS, facts)
    return facts


def by_answer(
    test: Days,
    probability: np.ndarray,
    alerts: np.ndarray,
    answer: np.ndarray,
    answers: Iterable[int],
) -> list[dict[str, Any]]:
    """Alerts and frauds for each level of the scorecard and each answer of a check."""
    given, found = level_numbers(probability), []
    for number, level in enumerate(LEVELS):
        for one in answers:
            rows = alerts & (given == number) & (answer == one)
            if rows.any():
                found.append(
                    {
                        "level": level.name,
                        "answer": one,
                        "alerts": int(rows.sum()),
                        "fraud": int(test.is_fraud[rows].sum()),
                        "mean_probability": round(float(probability[rows].mean()), 4),
                    }
                )
    return found


def influence(training: Days, labels: np.ndarray, validation: Days) -> dict[str, Any]:
    """Looks for wrong labels among the first reports, in two ways.

    CatBoost's object importance names the training payments that cost a model the most on later
    days. The other way ranks them by the distance between label and prediction, which is there
    after every training. The simulator knows the truth, so the wrong labels in front of both
    lists can be counted. `labels` are those after the review of `fraud_ml.labels`.
    """
    reported = training.reported()
    trees = second_opinion(*thin(training, reported))
    told, later = read_trees(trees)(training.rows), read_trees(trees)(validation.rows)
    known = validation.reported(by_day=TEST.stop)
    rows = np.flatnonzero(reported | (told > DOUBTED))
    judged = np.flatnonzero(known | (later > DOUBTED))[:MOST_JUDGED]
    places, costs = trees.get_object_importance(
        _pool(validation, judged, known), _pool(training, rows, reported), thread_count=8
    )
    by_cost = rows[np.array(places)[np.argsort(-np.array(costs), kind="stable")]]
    by_distance = rows[np.argsort(-np.abs(reported[rows] - told[rows]), kind="stable")]
    wrong = reported != training.is_fraud

    def found(ranked: np.ndarray, label: bool) -> list[int]:
        ranked = ranked[reported[ranked] == label]
        return [int(wrong[ranked[:first]].sum()) for first in FIRST]

    shown = by_cost[:EXAMPLES]
    names = np.array(["genuine", "fraud"])
    return {
        "payments": len(rows),
        "first": list(FIRST),
        "wrong_labels": {
            name: {
                "all": int((wrong & (reported == label))[rows].sum()),
                "by_object_importance": found(by_cost, label),
                "by_distance": found(by_distance, label),
            }
            for label, name in enumerate(names.tolist())
        },
        "examples": [
            {
                "day": row["day"],
                "reported": name,
                "after_review": corrected,
                "truth": truth,
                "probability": round(chance, 4),
                "values": {feature: row[feature] for feature in FEATURES},
            }
            for row, name, corrected, truth, chance in zip(
                training.rows[shown].to_dicts(),
                names[reported[shown].astype(int)].tolist(),
                names[labels[shown].astype(int)].tolist(),
                names[training.is_fraud[shown].astype(int)].tolist(),
                told[shown].tolist(),
                strict=True,
            )
        ],
    }


def name_version(trees: CatBoostClassifier, version: str) -> None:
    """Puts the version of the scorecard into the file, and takes out what is new in each run.

    CatBoost writes the time of the training and a random identifier. Without them the same
    training gives the same file.
    """
    metadata = trees.get_metadata()
    for name in ("train_finish_time", "model_guid"):
        del metadata[name]
    metadata["version"] = version


def packed(arrays: Mapping[str, np.ndarray]) -> bytes:
    file = io.BytesIO()
    np.savez_compressed(file, **arrays)
    return file.getvalue()


def _pool(days: Days, rows: np.ndarray, labels: np.ndarray) -> Pool:
    return Pool(for_trees(days.rows[rows]), labels[rows].astype(int), cat_features=list(NAMES))
