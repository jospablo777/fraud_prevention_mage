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

MODELS = Path(__file__).with_name("models")
PATH = MODELS / "scorecard.json"
VERSIONS = MODELS / "versions.npz"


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

    def of(self, columns: Mapping[str, Any]) -> np.ndarray:
        """The points of each payment."""
        return self.points[tuple(axis.places(columns[axis.feature]) for axis in self.axes)]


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
        # The part of the payments in each place of a feature's own table, for `up_to`.
        self._shares = {
            term["axes"][0]["feature"]: (own.axes[0], np.array(term["axes"][0].get("shares", ())))
            for term, own in zip(card["terms"], self.terms, strict=True)
            if len(own.axes) == 1
        }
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
        columns = self.columns(payments)
        return np.column_stack([term.of(columns) for term in self.terms])

    def columns(
        self, payments: Sequence[Mapping[str, Any]] | Mapping[str, np.ndarray]
    ) -> Mapping[str, Any]:
        if isinstance(payments, Mapping):
            return payments
        return {name: [payment[name] for payment in payments] for name in self.features}

    def probability(self, points: np.ndarray) -> np.ndarray:
        """Of fraud. The points are log-odds that add up to those of the payment."""
        return 1 / (1 + np.exp(-(self.base + points.sum(axis=1))))

    def up_to(self, feature: str, values: np.ndarray) -> np.ndarray:
        """The part of the usual payments whose value is in the range of this one, or lower."""
        axis, shares = self._shares[feature]
        return np.cumsum(shares)[axis.places(values)]

    def by_feature(self, points: np.ndarray) -> np.ndarray:
        """The same points per feature. Each row keeps its sum."""
        return points @ self._share


class Versions:
    """The eight models whose mean is the scorecard.

    Each was fitted on another sample of the training payments. Where they give a payment
    different levels, its score is near a limit or depends on few payments of the training.
    The library calls them outer bags:
    https://interpret.ml/docs/python/api/ExplainableBoostingClassifier.html
    """

    def __init__(self, card: Scorecard, arrays: Mapping[str, np.ndarray]) -> None:
        if (version := str(arrays["version"])) != card.version:
            raise ValueError(f"Versions of the scorecard {version}, but it is {card.version}")
        self.card = card
        self.base = arrays["base"]
        self.tables: list[tuple[tuple[Axis, ...], np.ndarray]] = []
        for number, term in enumerate(card.terms):
            axes = term.axes
            # The scorecard joins neighbouring ranges with equal points. Here they can differ.
            if (cuts := arrays.get(f"cuts_{number}")) is not None:
                axes = (Axis(axes[0].feature, cuts),)
            self.tables.append((axes, arrays[f"thousandths_{number}"] / 1000))

    @classmethod
    def load(cls, path: Path = VERSIONS) -> Self:
        with np.load(path, allow_pickle=False) as arrays:
            return cls(current(), dict(arrays))

    def probability(
        self, payments: Sequence[Mapping[str, Any]] | Mapping[str, np.ndarray]
    ) -> np.ndarray:
        """Of fraud, with a row per payment and a column per version."""
        columns = self.card.columns(payments)
        sums = self.base
        for axes, points in self.tables:
            places = tuple(axis.places(columns[axis.feature]) for axis in axes)
            sums = sums + points[:, *places].T
        return 1 / (1 + np.exp(-sums))


@cache
def current() -> Scorecard:
    """The scorecard that this version of the service carries, read once."""
    return Scorecard.load()


def _axis(axis: Mapping[str, Any]) -> Axis:
    cuts = None if "cuts" not in axis else np.array(axis["cuts"], dtype=np.float64)
    return Axis(axis["feature"], cuts, tuple(axis.get("names", ())))
