"""The fraud model as tables of points.

The score of a payment is a sum: points for the value of each feature, and points for a few
pairs of features that say more together. `fraud_ml` fits the tables. This module reads them,
so the parts of the sum are the explanation of the score.

Sources of this kind of model:
  Lou et al. (2013), Accurate Intelligible Models with Pairwise Interactions,
      https://doi.org/10.1145/2487575.2487579
  Nori et al. (2019), InterpretML: A Unified Framework for Machine Learning Interpretability,
      https://arxiv.org/abs/1909.09223
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any, Self

import numpy as np

PATH = Path(__file__).with_name("models") / "scorecard.json"


@dataclass(frozen=True, slots=True)
class Axis:
    """Finds the place of a value in a table.

    The first place is for a missing value and the last one for a name never seen in
    training. Between them are the names, or the ranges between the cuts of a number.
    """

    feature: str
    cuts: np.ndarray | None = None
    names: tuple[str, ...] = ()

    def __len__(self) -> int:
        return 2 + (len(self.names) if self.cuts is None else len(self.cuts) + 1)

    def places(self, values: Sequence[Any] | np.ndarray) -> np.ndarray:
        if self.cuts is None:
            place = {None: 0} | {name: number for number, name in enumerate(self.names, 1)}
            unknown = len(self) - 1
            return np.array([place.get(value, unknown) for value in values], dtype=np.intp)
        numbers = np.array(values, dtype=np.float64)  # None becomes NaN
        found = 1 + np.searchsorted(self.cuts, numbers, side="right")
        return np.where(np.isnan(numbers), 0, found)


@dataclass(frozen=True, slots=True)
class Term:
    """The points of one feature, or of a pair of features."""

    axes: tuple[Axis, ...]
    points: np.ndarray

    def __post_init__(self) -> None:
        if self.points.shape != tuple(map(len, self.axes)):
            raise ValueError(f"The table of {self.name} does not fit its axes")

    @property
    def name(self) -> str:
        return " and ".join(axis.feature for axis in self.axes)


class Scorecard:
    def __init__(self, card: Mapping[str, Any]) -> None:
        self.version: str = card["version"]
        self.base: float = card["base"]
        self.review_cost: float = card["policy"]["review_cost"]
        self.fraud_fee: float = card["policy"]["fraud_fee"]
        self.features: tuple[str, ...] = tuple(card["features"])
        # Empty while a training is at work: the test comes after the scorecard.
        self.tested_on: dict[str, Any] = card.get("tested_on", {})
        self.terms = tuple(
            Term(tuple(map(_axis, term["axes"])), np.array(term["points"]))
            for term in card["terms"]
        )
        # A pair gives half of its points to each of its features.
        self._share = np.array(
            [
                [
                    sum(axis.feature == name for axis in term.axes) / len(term.axes)
                    for name in self.features
                ]
                for term in self.terms
            ]
        )

    @classmethod
    def load(cls, path: Path = PATH) -> Self:
        return cls(json.loads(path.read_text()))

    def points(
        self, payments: Sequence[Mapping[str, Any]] | Mapping[str, np.ndarray]
    ) -> np.ndarray:
        """The points of each payment (row) for each term (column).

        Takes a list of payments, or the features as columns for many of them at once.
        """
        if isinstance(payments, Mapping):
            columns = payments
        else:
            columns = {name: [payment[name] for payment in payments] for name in self.features}
        return np.column_stack(
            [
                term.points[tuple(axis.places(columns[axis.feature]) for axis in term.axes)]
                for term in self.terms
            ]
        )

    def probability(self, points: np.ndarray) -> np.ndarray:
        """Of fraud. The points are log-odds that add up to those of the payment."""
        return 1 / (1 + np.exp(-(self.base + points.sum(axis=1))))

    def by_feature(self, points: np.ndarray) -> np.ndarray:
        """The same points per feature. Each row keeps its sum."""
        return points @ self._share


@cache
def current() -> Scorecard:
    """The scorecard that this version of the service carries, read once."""
    return Scorecard.load()


def _axis(axis: Mapping[str, Any]) -> Axis:
    cuts = None if "cuts" not in axis else np.array(axis["cuts"], dtype=np.float64)
    return Axis(axis["feature"], cuts, tuple(axis.get("names", ())))
