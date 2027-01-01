"""What payments usually look like, and a label for the few that look different.

The scorecard knows the fraud of its training. Something new can only stand out by being rare, so a
second model looks at how rare a payment is and at nothing else. Rare is not fraudulent: nine of
ten unusual payments are genuine. The label has its own reasons and never changes a score.

The model is an isolation forest. It splits payments at random until each is alone, and a payment
that is alone after few splits is unusual. `learn_usual` fits it with scikit-learn on two weeks of
payments. Here its trees are plain arrays, so an app can judge a made-up payment without that
library, and nothing has to be unpickled.

Sources:
  Liu, Ting and Zhou (2012), Isolation-Based Anomaly Detection,
      https://doi.org/10.1145/2133360.2133363
  scikit-learn, IsolationForest,
      https://scikit-learn.org/stable/modules/generated/sklearn.ensemble.IsolationForest.html
"""

from __future__ import annotations

import io
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Any, Self

import numpy as np

from fraud_prevention_pipeline.explanations import THEME
from fraud_prevention_pipeline.features import FEATURES

NAMES = ("channel", "category")
NUMBERS = tuple(name for name in FEATURES if name not in NAMES)
# A few very large values would take most of the splits. The logarithm brings them closer.
SKEWED = (
    "amount",
    "times_usual_amount",
    "spent_24h",
    "minutes_since_last",
    "travel_kmh",
    "payments_1h",
    "payments_24h",
    "small_payments_1h",
    "same_amount_1h",
)
MISSING = -1.0  # below every known value
ROWS_AT_ONCE = 2000
LEAST_SHARE = 0.25  # a detail that matters less is no reason for the label
RARE = 0.05  # nor is a value that more than one payment in 20 has
LABELLED = 0.005  # the part of all payments that gets the label
DAYS_AFTER = 2  # A forest judges the payments of its own days and of so many days after them.
# The parts of the payments for which the file has the score. They lie closer near the top.
RANKS = 1 - np.geomspace(1, 1e-4, 200)


@dataclass(frozen=True, slots=True)
class Reason:
    """A detail that makes a payment unusual."""

    feature: str
    share: float
    """The part of the way back to the limit that the usual value of this detail would go."""
    alone: bool
    """With the usual value of this one detail, the payment would have no label."""


class Usual:
    """The forest, the usual value of each detail, and how often each value occurs."""

    def __init__(self, arrays: Mapping[str, np.ndarray]) -> None:
        self.arrays = arrays
        self.limit = float(arrays["limit"])
        self.values = {
            name: float(value) for name, value in zip(NUMBERS, arrays["usual"], strict=True)
        }
        self.shares = {
            name: dict(
                zip(
                    arrays[f"{name}_names"].tolist(),
                    arrays[f"{name}_shares"].tolist(),
                    strict=True,
                )
            )
            for name in NAMES
        }

    @classmethod
    def read(cls, file: bytes) -> Self:
        with np.load(io.BytesIO(file), allow_pickle=False) as arrays:
            return cls(dict(arrays))

    def file(self) -> bytes:
        file = io.BytesIO()
        np.savez_compressed(file, **self.arrays)
        return file.getvalue()

    def score(
        self, payments: Sequence[Mapping[str, Any]] | Mapping[str, Sequence[Any]]
    ) -> np.ndarray:
        """Between 0 and 1. Payments above `limit` get the label."""
        return self._score(inputs(payments, self.shares))

    def rank(self, score: float) -> float:
        """The part of the payments that are less unusual than one with this score."""
        return float(np.interp(score, self.arrays["scores"], RANKS))

    def at_least(self, feature: str, value: Any) -> tuple[str, float]:
        """How rare a value is: the part of the payments with one this `low` or this `high`.

        A name or a missing value has no order. For it, the part with the `same` one counts.
        """
        if feature in NAMES:
            return "same", self.shares[feature].get(value, 0.0)
        if value is None:
            return "same", 1 - float(self.arrays[f"{feature}_up_to"][-1])
        values, up_to = self.arrays[f"{feature}_values"], self.arrays[f"{feature}_up_to"]
        value = three_digits(np.array([value]))[0]
        after = int(np.searchsorted(values, value, side="right"))
        before = int(np.searchsorted(values, value, side="left"))
        low = float(up_to[after - 1]) if after else 0.0
        high = float(up_to[-1] - (up_to[before - 1] if before else 0.0))
        return ("low", low) if low <= high else ("high", high)

    def reasons(self, payment: Mapping[str, Any], most: int = 3) -> list[Reason]:
        """The details that make a payment unusual, the strongest first, one per theme.

        Each detail gets its usual value, one at a time, and the forest judges again. The list
        is empty if no value is rare on its own, only the combination of them.
        """
        rows = inputs([payment], self.shares).repeat(1 + len(FEATURES), axis=0)
        typical = self._typical(payment)
        for place, name in enumerate(FEATURES):
            rows[1 + place, place] = typical[name]
        before, *after = self._score(rows).tolist()
        if before <= self.limit:
            return []
        found = [
            Reason(name, (before - score) / (before - self.limit), score <= self.limit)
            for name, score in zip(FEATURES, after, strict=True)
        ]
        first_of_theme: dict[str, Reason] = {}
        for one in sorted(found, key=lambda one: -one.share):
            rare = self.at_least(one.feature, payment[one.feature])[1] <= RARE
            if rare and one.share >= LEAST_SHARE:
                first_of_theme.setdefault(THEME[one.feature], one)
        return list(first_of_theme.values())[:most]

    def _typical(self, payment: Mapping[str, Any]) -> dict[str, float]:
        """The usual value of each detail, as an input of the forest."""
        typical = {name: _number(name, value) for name, value in self.values.items()}
        if payment["channel"] != "online":
            typical["device_days"] = MISSING  # a terminal in a shop sees no device
        for name in NAMES:
            typical[name] = -np.log(max(self.shares[name].values()))
        return typical

    def _score(self, rows: np.ndarray) -> np.ndarray:
        parts = [
            self._depth(rows[start : start + ROWS_AT_ONCE])
            for start in range(0, len(rows), ROWS_AT_ONCE)
        ]
        return 2 ** -(np.concatenate(parts) / float(self.arrays["depth_of_random"]))

    def _depth(self, rows: np.ndarray) -> np.ndarray:
        """The mean number of splits until each payment is alone."""
        roots, feature = self.arrays["roots"], self.arrays["feature"]
        threshold, right = self.arrays["threshold"], self.arrays["right"]
        node = np.broadcast_to(roots, (len(rows), len(roots))).copy()
        row = np.arange(len(rows))[:, None]
        while (inner := feature[node] >= 0).any():
            goes_left = rows[row, feature[node]] <= threshold[node]
            # In scikit-learn's order, the left branch is the next node.
            node = np.where(inner, np.where(goes_left, node + 1, node + right[node]), node)
        return self.arrays["depth"][node].mean(axis=1, dtype=np.float64)


def knows(first_day: date, last_day: date, paid_at: Any) -> Any:
    """Whether a forest of these days can judge a payment at this time, or each one of a column.

    In the first weeks of a stream every card is new. A later forest would find all payments of
    these weeks rare. One that learned from them finds the later payments rare: after six weeks
    it labels 8% of them in place of 0.5% (benchmarks/cases.py). A new system has such a forest
    for a minute, because its history arrives at once.
    """
    first, last = (datetime.combine(day, time.min, UTC) for day in (first_day, last_day))
    return (paid_at >= first) & (paid_at < last + timedelta(days=1 + DAYS_AFTER))


def inputs(
    payments: Sequence[Mapping[str, Any]] | Mapping[str, Sequence[Any]],
    shares: Mapping[str, Mapping[str, float]],
) -> np.ndarray:
    """The numbers that the forest sees, one row per payment.

    A name becomes the logarithm of how rare it is. A name that the days of the learning did
    not have is as rare as one payment in a million.
    """
    if not isinstance(payments, Mapping):
        payments = {name: [payment[name] for payment in payments] for name in FEATURES}
    columns = []
    for name in FEATURES:
        if name in NAMES:
            rare = {one: -np.log(share) for one, share in shares[name].items()}
            unknown = -np.log(1e-6)
            columns.append(np.array([rare.get(one, unknown) for one in payments[name]]))
        else:
            columns.append(_number(name, np.array(payments[name], dtype=np.float64)))
    return np.column_stack(columns).astype(np.float32)


def _number(name: str, value: np.ndarray | float) -> Any:
    known = np.log1p(value) if name in SKEWED else value
    return np.where(np.isnan(value), MISSING, known)


def three_digits(values: np.ndarray) -> np.ndarray:
    """Values rounded to three digits, so that a long table of them gets short."""
    size = np.floor(np.log10(np.maximum(np.abs(values), 1e-9)))
    step = 10.0 ** (size - 2)
    return (np.round(values / step) * step).astype(np.float32)


def steps_of(values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """The different values of a detail, and the part of all payments up to each of them.

    The last part is below 1 if the detail is sometimes missing.
    """
    found, counts = np.unique(three_digits(values[~np.isnan(values)]), return_counts=True)
    return found, np.cumsum(counts) / len(values)


def forest_arrays(forest: Any) -> dict[str, np.ndarray]:
    """The trees of a fitted `sklearn.ensemble.IsolationForest`, one after the other.

    `right` counts the nodes from a split to its right branch. `depth` of a leaf is its depth
    plus the splits that the payments left in it would still need.
    """
    trees = [one.tree_ for one in forest.estimators_]
    sizes = [tree.node_count for tree in trees]
    steps = [np.maximum(tree.children_right - np.arange(tree.node_count), 0) for tree in trees]
    depths = []
    for tree in trees:
        depth = np.zeros(tree.node_count)
        for node in range(tree.node_count):  # a split comes before its branches
            if tree.children_left[node] >= 0:
                depth[tree.children_left[node]] = depth[tree.children_right[node]] = depth[node] + 1
        leaf = tree.children_left < 0
        depths.append(np.where(leaf, depth + _splits_to_come(tree.n_node_samples), 0))
    return {
        "roots": np.cumsum([0, *sizes[:-1]], dtype=np.int32),
        "feature": np.concatenate([np.maximum(tree.feature, -1) for tree in trees]).astype(np.int8),
        "threshold": _rounded_down(np.concatenate([tree.threshold for tree in trees])),
        "right": np.concatenate(steps).astype(np.int16),
        "depth": np.concatenate(depths).astype(np.float32),
        "depth_of_random": _splits_to_come(np.array(forest.max_samples_)),
    }


def _rounded_down(thresholds: np.ndarray) -> np.ndarray:
    """Short numbers that no payment passes on another side: its inputs are short as well."""
    near = thresholds.astype(np.float32)
    return np.where(near > thresholds, np.nextafter(near, np.float32(-np.inf)), near)


def _splits_to_come(payments: np.ndarray) -> np.ndarray:
    """The mean number of random splits that single out one of so many payments (equation 1)."""
    many = np.maximum(payments, 3).astype(np.float64)
    harmonic = np.log(many - 1) + np.euler_gamma
    mean = 2 * harmonic - 2 * (many - 1) / many
    return np.select([payments <= 1, payments == 2], [0.0, 1.0], mean)
