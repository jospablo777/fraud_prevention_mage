"""What the score would be if some details of a payment were different.

The details depend on each other. Another amount is another multiple of the usual amount and
another sum of the day, and a payment ten minutes after the last one is not the only one in the
hour. So details that nobody set move along, and a payment that cannot exist is never scored.
The rules below hold for each of the 3.9 million payments that the simulator makes in 84 days.

A scorecard is a sum of tables, so its curves are steps whose edges are known. They are computed
at each step here, and the limits between two levels are exact.

Sources:
  Wachter, Mittelstadt and Russell (2018), Counterfactual Explanations Without Opening the Black
      Box, the smallest change that gives another result, https://arxiv.org/abs/1711.00399
  Mothilal, Sharma and Tan (2020), Explaining Machine Learning Classifiers through Diverse
      Counterfactual Explanations, several different answers in place of the closest one,
      https://doi.org/10.1145/3351095.3372850
  Wang et al. (2023), GAM Coach, the same for additive models such as this scorecard,
      https://arxiv.org/abs/2302.14165
  Biecek and Burzykowski (2021), Explanatory Model Analysis, chapter on ceteris paribus profiles,
      https://ema.drwhy.ai/ceterisParibus.html
  Gower (1971), A General Coefficient of Similarity and Some of Its Properties, the distance
      between payments that have numbers and names, https://doi.org/10.2307/2528823
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from itertools import combinations, product
from typing import Any

import numpy as np

from fraud_prevention_pipeline.features import (
    BLOCKS,
    CATEGORIES,
    CHANNELS,
    FEATURES,
    MEDIAN_LOG_AMOUNT,
    MEMORY_DAYS,
    SMALL_AMOUNT,
)
from fraud_prevention_pipeline.risk import level_numbers, shapley_values
from fraud_prevention_pipeline.scorecard import Scorecard

type Table = dict[str, np.ndarray]
type Column = Callable[[Table], np.ndarray]

HOUR, DAY = 60, 1440  # in minutes
NAMES = {"channel": CHANNELS, "category": CATEGORIES}
AGES = ("shop_days", "device_days", "country_days")
COUNTS = ("payments_1h", "payments_24h", "small_payments_1h", "same_amount_1h")

# Values to try, round enough to say aloud.
DAYS = (0.0, 1 / 24, 0.25, 1, 2, 3, 5, 7, 10, MEMORY_DAYS)
SHARES = (0.01, 0.02, 0.05, 0.08, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5)
LADDERS: dict[str, tuple[Any, ...]] = {
    "amount": (1, 2, 5, 10, 20, 30, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 1500, 2000, 5000),
    "times_usual_amount": (0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 3, 4, 6, 8, 12, 16, 25, 50),
    "spent_24h": (5, 10, 20, 50, 100, 200, 300, 500, 750, 1000, 1500, 2000, 3000, 5000),
    "payments_1h": (1, 2, 3, 4, 5, 6, 8, 10, 15),
    "payments_24h": (1, 2, 3, 4, 5, 6, 8, 10, 15, 20, 30),
    "small_payments_1h": (0, 1, 2, 3, 4, 5, 6, 8, 10),
    "same_amount_1h": (1, 2, 3, 4, 5, 6, 8, 10),
    "minutes_since_last": (1, 5, 15, 30, 60, 120, 240, 480, 720, 1440, 2880, 4320, 10080),
    "travel_kmh": (0, 10, 50, 100, 200, 300, 600, 900, 2000, 10000),
    "shop_days": DAYS,
    "device_days": DAYS,
    "country_days": DAYS,
    "category_share": SHARES,
    "hour_share": SHARES,
    "history_days": DAYS[1:],
    "channel": CHANNELS,
    "category": CATEGORIES,
}
# The part of the axis that a curve shows. Few payments lie outside.
RANGES: dict[str, tuple[float, float]] = {
    "amount": (0.5, 5000),
    "times_usual_amount": (0.02, 100),
    "spent_24h": (0.5, 10000),
    "payments_1h": (1, 15),
    "payments_24h": (1, 30),
    "small_payments_1h": (0, 10),
    "same_amount_1h": (1, 15),
    "minutes_since_last": (0.5, 14 * DAY),
    "travel_kmh": (0, 20000),
    "shop_days": (0, MEMORY_DAYS),
    "device_days": (0, MEMORY_DAYS),
    "country_days": (0, MEMORY_DAYS),
    "category_share": (0.002, 0.7),
    "hour_share": (0.002, 0.7),
    "history_days": (1 / 24, MEMORY_DAYS),
}

# The direction in which a detail is expected to lower the risk. The scorecard learned a few dents
# from little data, such as less fraud at 10,000 km/h. A suggestion never uses one of them.
SAFER = {
    "amount": -1,
    "times_usual_amount": -1,
    "spent_24h": -1,
    "payments_1h": -1,
    "payments_24h": -1,
    "small_payments_1h": -1,
    "same_amount_1h": -1,
    "minutes_since_last": 1,
    "travel_kmh": -1,
    "shop_days": 1,
    "device_days": 1,
    "country_days": 1,
    "category_share": 1,
    "hour_share": 1,
    "history_days": 1,
}

# What a card has before its first payment, as `features.observe` counts it.
FIRST_CATEGORY_SHARE = round(1 / len(CATEGORIES), 4)
FIRST_HOUR_SHARE = round(1 / BLOCKS, 4)
MEDIAN_AMOUNT = float(np.expm1(MEDIAN_LOG_AMOUNT))

ROUNDS = 8  # of repairs. Three are enough for all pairs of changes in the tests.


# --- What holds for every payment ---


@dataclass(frozen=True, slots=True)
class Rule:
    """A statement about a payment, and the details that can move to make it true."""

    text: str
    holds: Column
    repairs: tuple[tuple[str, Column], ...]


def _first(at: Table) -> np.ndarray:
    return np.isnan(at["minutes_since_last"])


def _above_small(at: Table) -> np.ndarray:
    return (at["amount"] > SMALL_AMOUNT).astype(float)


def _a_day(at: Table) -> np.ndarray:
    return np.full(len(at["amount"]), float(DAY))


def _age_rule(name: str, thing: str) -> Rule:
    return Rule(
        f"A card cannot know a {thing} for longer than its own history.",
        lambda at: ~(at[name] > at["history_days"] + 1e-3),
        ((name, lambda at: at["history_days"]), ("history_days", lambda at: at[name])),
    )


def _habit_rule(name: str, value: Column) -> Rule:
    return Rule(
        "A card has no habits at its first payment.",
        lambda at: ~_first(at) | np.isclose(at[name], value(at), atol=2e-3),
        ((name, value), ("minutes_since_last", _a_day)),
    )


# Counts come first, because the time since the last payment and the history follow from them.
RULES = (
    Rule(
        "Small payments are part of the payments of the hour.",
        lambda at: at["small_payments_1h"] + _above_small(at) <= at["payments_1h"],
        (
            ("small_payments_1h", lambda at: at["payments_1h"] - _above_small(at)),
            ("payments_1h", lambda at: at["small_payments_1h"] + _above_small(at)),
        ),
    ),
    Rule(
        "Payments with the same amount are part of the payments of the hour.",
        lambda at: at["same_amount_1h"] <= at["payments_1h"],
        (
            ("same_amount_1h", lambda at: at["payments_1h"]),
            ("payments_1h", lambda at: at["same_amount_1h"]),
        ),
    ),
    Rule(
        "A payment of up to €2 is a small one, and so are those with the same amount.",
        lambda at: (_above_small(at) > 0) | (at["small_payments_1h"] >= at["same_amount_1h"]),
        (
            ("small_payments_1h", lambda at: at["same_amount_1h"]),
            ("same_amount_1h", lambda at: np.maximum(1, at["small_payments_1h"])),
        ),
    ),
    Rule(
        "A payment cannot be a small one and have the same amount as a larger one.",
        lambda at: (
            (_above_small(at) == 0)
            | (at["small_payments_1h"] + at["same_amount_1h"] <= at["payments_1h"])
        ),
        (
            (
                "same_amount_1h",
                lambda at: np.maximum(1, at["payments_1h"] - at["small_payments_1h"]),
            ),
            (
                "small_payments_1h",
                lambda at: np.maximum(0, at["payments_1h"] - at["same_amount_1h"]),
            ),
            ("payments_1h", lambda at: at["small_payments_1h"] + at["same_amount_1h"]),
        ),
    ),
    Rule(
        "The payments of the hour are part of those of the 24 hours.",
        lambda at: at["payments_1h"] <= at["payments_24h"],
        (
            ("payments_24h", lambda at: at["payments_1h"]),
            ("payments_1h", lambda at: at["payments_24h"]),
        ),
    ),
    Rule(
        "A payment less than an hour ago counts among the payments of the hour.",
        lambda at: (at["minutes_since_last"] < HOUR) == (at["payments_1h"] > 1),
        (
            ("payments_1h", lambda at: np.where(at["minutes_since_last"] < HOUR, 2.0, 1.0)),
            ("minutes_since_last", lambda at: np.where(at["payments_1h"] > 1, 30.0, 120.0)),
        ),
    ),
    Rule(
        "A payment less than a day ago counts among the payments of the 24 hours.",
        lambda at: (at["minutes_since_last"] < DAY) == (at["payments_24h"] > 1),
        (
            (
                "payments_24h",
                lambda at: np.where(
                    at["minutes_since_last"] < DAY, np.maximum(2, at["payments_1h"]), 1.0
                ),
            ),
            ("minutes_since_last", lambda at: np.where(at["payments_24h"] > 1, 720.0, 2880.0)),
        ),
    ),
    Rule(
        "The sum of 24 hours includes this payment and those with the same amount.",
        lambda at: at["spent_24h"] >= at["same_amount_1h"] * at["amount"] - 0.02,
        (
            ("spent_24h", lambda at: at["same_amount_1h"] * at["amount"]),
            (
                "same_amount_1h",
                lambda at: np.maximum(1, at["spent_24h"] // np.maximum(at["amount"], 0.01)),
            ),
        ),
    ),
    Rule(
        "Without another payment in 24 hours, the sum is the amount of this one.",
        lambda at: (at["payments_24h"] > 1) | (np.abs(at["spent_24h"] - at["amount"]) < 0.02),
        (
            ("spent_24h", lambda at: at["amount"]),
            ("payments_24h", lambda at: np.full(len(at["amount"]), 2.0)),
        ),
    ),
    Rule(
        "Only the first payment of a card has no payment before it.",
        lambda at: _first(at) == np.isnan(at["travel_kmh"]),
        (
            ("travel_kmh", lambda at: np.where(_first(at), np.nan, 0.0)),
            ("minutes_since_last", _a_day),
        ),
    ),
    Rule(
        "The history of a card begins with its first payment.",
        lambda at: (
            (_first(at) == (at["history_days"] == 0))
            | ((at["history_days"] == 0) & (at["minutes_since_last"] < 0.1))
        ),
        (
            (
                "history_days",
                lambda at: np.where(
                    _first(at), 0.0, np.minimum(at["minutes_since_last"] / DAY, MEMORY_DAYS)
                ),
            ),
            (
                "minutes_since_last",
                lambda at: np.where(
                    at["history_days"] == 0, np.nan, np.minimum(at["history_days"], 1) * DAY
                ),
            ),
        ),
    ),
    Rule(
        "The payment before cannot be older than the history of the card.",
        lambda at: (
            _first(at)
            | (at["history_days"] >= MEMORY_DAYS - 0.01)
            | (at["minutes_since_last"] <= at["history_days"] * DAY + 1)
        ),
        (
            (
                "history_days",
                lambda at: np.minimum(at["minutes_since_last"] / DAY, MEMORY_DAYS),
            ),
            ("minutes_since_last", lambda at: at["history_days"] * DAY),
        ),
    ),
    _age_rule("shop_days", "shop"),
    _age_rule("device_days", "device"),
    _age_rule("country_days", "country"),
    _habit_rule("times_usual_amount", lambda at: (1 + at["amount"]) / (1 + MEDIAN_AMOUNT)),
    _habit_rule("category_share", lambda at: np.full(len(at["amount"]), FIRST_CATEGORY_SHARE)),
    _habit_rule("hour_share", lambda at: np.full(len(at["amount"]), FIRST_HOUR_SHARE)),
    Rule(
        "Only online payments tell the device.",
        lambda at: (at["channel"] == "online") | np.isnan(at["device_days"]),
        (
            ("device_days", lambda at: np.full(len(at["amount"]), np.nan)),
            ("channel", lambda at: np.full(len(at["amount"]), "online", dtype=object)),
        ),
    ),
)


# --- Made-up payments ---


@dataclass(frozen=True, slots=True)
class Scenarios:
    """Payments that differ from a real one. `broken` has a column per rule."""

    values: Table
    broken: np.ndarray

    def __len__(self) -> int:
        return len(self.broken)

    @property
    def possible(self) -> np.ndarray:
        return ~self.broken.any(axis=1)

    def problems(self, row: int) -> list[str]:
        return [rule.text for rule, broken in zip(RULES, self.broken[row], strict=True) if broken]

    def payment(self, row: int) -> dict[str, Any]:
        """One of them in the form of a real payment."""
        return {name: _plain(name, self.values[name][row]) for name in FEATURES}


def follow(
    payment: Mapping[str, Any],
    changes: Mapping[str, Sequence[Any] | np.ndarray],
    by_hand: Mapping[str, np.ndarray] | None = None,
) -> Scenarios:
    """The payment with some details changed, and with all others moved along.

    `changes` has a column of values per changed detail. `by_hand` says for which rows each of
    them counts, by default for all. What was changed by hand never moves. Two such details
    that contradict each other leave a broken rule.
    """
    count = len(next(iter(changes.values())))
    at = {name: np.full(count, _known(name, payment[name])) for name in FEATURES}
    hands = {name: np.zeros(count, bool) for name in FEATURES}
    for name, values in changes.items():
        rows = np.ones(count, bool) if by_hand is None else by_hand[name]
        column = np.array(values, dtype=object if name in NAMES else np.float64)
        at[name], hands[name] = np.where(rows, column, at[name]), rows
    # A detail that had to move has a reason for its new value. Another rule moves it again
    # only if nothing else can.
    settled = {name: rows.copy() for name, rows in hands.items()}
    _move_along(payment, at, hands, settled)
    for _ in range(ROUNDS):
        calm = True
        for rule in RULES:
            broken = ~rule.holds(at)
            for kept in (settled, hands):
                for name, value in rule.repairs:
                    rows = broken & ~kept[name]
                    if rows.any():
                        at[name] = np.where(rows, value(at), at[name])
                        settled[name] |= rows
                        broken, calm = broken & ~rows, False
        if calm:
            break
    return Scenarios(at, np.column_stack([~rule.holds(at) for rule in RULES]))


def _move_along(
    payment: Mapping[str, Any], at: Table, hands: Mapping[str, np.ndarray], settled: Table
) -> None:
    """What follows at once from another amount, another time or another channel."""
    before, amount = float(payment["amount"]), at["amount"]
    small = payment["small_payments_1h"] - (before <= SMALL_AMOUNT) + (amount <= SMALL_AMOUNT)
    ratio = (1 + amount) / (1 + before)
    other = hands["amount"] & (amount != before)
    moved = {
        "times_usual_amount": (other, payment["times_usual_amount"] * ratio),
        "spent_24h": (other, payment["spent_24h"] - before + amount),
        "small_payments_1h": (other, small),
        "same_amount_1h": (other, 1.0),
    }
    minutes, was = at["minutes_since_last"], payment["minutes_since_last"]
    if was is not None:
        # The places stay, so the speed depends on the time between the payments.
        distance = payment["travel_kmh"] * max(was / HOUR, 1 / HOUR)
        moved["travel_kmh"] = (
            hands["minutes_since_last"],
            distance / np.maximum(minutes / HOUR, 1 / HOUR),
        )
    if payment["channel"] != "online":
        # An online payment that did not hide its device usually comes from a known one.
        moved["device_days"] = (at["channel"] == "online", at["history_days"])
    for name, (rows, values) in moved.items():
        rows = rows & ~hands[name]
        at[name] = np.where(rows, values, at[name])
        settled[name] |= rows


def _known(name: str, value: Any) -> Any:
    return value if name in NAMES else (np.nan if value is None else float(value))


def _plain(name: str, value: Any) -> Any:
    if name in NAMES:
        return str(value)
    if np.isnan(value):
        return None
    return int(value) if name in COUNTS else round(float(value), 4)


# --- Questions about a payment ---


@dataclass(frozen=True, slots=True)
class Curve:
    """The probability for every value of one detail, with the others moving along.

    Between two `starts` nothing changes, and the first one is the lowest value that can be. A
    name has one value per name. The payment itself can lie beside its curve: with any other
    amount, it is no longer the fourth with the same one.
    """

    feature: str
    starts: np.ndarray
    probability: np.ndarray
    missing: float | None
    """The probability without a value, if the detail can be missing for this payment."""


@dataclass(frozen=True, slots=True)
class Option:
    """A set of changes that gives the score another level."""

    changes: dict[str, Any]
    payment: dict[str, Any]
    probability: float
    distance: float


@dataclass(frozen=True, slots=True)
class Search:
    options: list[Option]
    """One per set of details, the smallest first."""
    parts: dict[str, int]
    """How many of these sets need each detail."""


class WhatIf:
    """Answers questions about made-up payments with the scorecard of the stream."""

    def __init__(self, card: Scorecard) -> None:
        self.card = card
        self.cuts: dict[str, np.ndarray] = {}
        for name in RANGES:
            found = [
                axis.cuts
                for term in card.terms
                for axis in term.axes
                if axis.feature == name and axis.cuts is not None
            ]
            self.cuts[name] = np.unique(np.concatenate([[], *found]))

    def probability(self, scenarios: Scenarios) -> np.ndarray:
        return self.card.probability(self.card.points(scenarios.values))

    def effects(self, payment: Mapping[str, Any], changes: Mapping[str, Any]) -> dict[str, float]:
        """What each change adds to the probability in percentage points, with what it moves.

        The effect of a change depends on those made before it. This is the mean over all
        orders, so the effects sum to the whole difference.
        """
        count = 1 << len(changes)
        by_hand = {
            name: (np.arange(count) >> place & 1).astype(bool) for place, name in enumerate(changes)
        }
        columns = {name: [value] * count for name, value in changes.items()}
        probability = self.probability(follow(payment, columns, by_hand))
        return dict(zip(changes, shapley_values(100 * probability), strict=True))

    def curve(self, payment: Mapping[str, Any], feature: str) -> Curve:
        """Exact: one value from each step of the scorecard, also of the details that follow."""
        if feature in NAMES:
            names = np.array(NAMES[feature], dtype=object)
            return Curve(feature, names, self.probability(follow(payment, {feature: names})), None)
        low = max(RANGES[feature][0], _lowest(payment, feature))
        high = max(RANGES[feature][1], low)
        if feature in COUNTS:
            starts = inside = np.arange(low, high + 1)
        else:
            edges = self._edges(payment, feature)
            starts = np.unique(np.concatenate([[low], edges[(edges > low) & (edges < high)]]))
            inside = (starts + np.append(starts[1:], high)) / 2
            if feature == "amount":
                inside = inside.round(2)  # Just above €2.00 begins another step.
            if low == 0:  # a new shop or no distance is a value of its own
                starts, inside = np.insert(starts, 1, 1e-4), np.insert(inside, 0, 0.0)
        can_miss = feature == "minutes_since_last" or (
            feature == "device_days" and payment["channel"] == "online"
        )
        values = np.append(inside, np.nan) if can_miss else inside
        found = self.probability(follow(payment, {feature: values}))
        missing = float(found[-1]) if can_miss else None
        found = found[: len(inside)]
        new = np.r_[True, np.abs(np.diff(found)) > 1e-9]
        return Curve(feature, starts[new], found[new], missing)

    def _edges(self, payment: Mapping[str, Any], feature: str) -> np.ndarray:
        """The values at which the score can jump, on the scale of this detail.

        On a young card the history, the ages and the time since the last payment push each other,
        so each of them has the steps of the others.
        """
        edges = [self.cuts[feature]]
        if feature == "amount":
            before = payment["amount"]
            usual = (1 + before) / max(payment["times_usual_amount"], 1e-3)
            edges += [
                self.cuts["times_usual_amount"] * usual - 1,
                self.cuts["spent_24h"] - payment["spent_24h"] + before,
                np.array([SMALL_AMOUNT + 0.005]),  # between two cents, where no amount lies
            ]
        elif feature == "minutes_since_last":
            edges += [np.array([HOUR, DAY], dtype=np.float64), self.cuts["history_days"] * DAY]
            if payment["travel_kmh"]:
                hours = max(payment["minutes_since_last"], 1) / HOUR
                distance = payment["travel_kmh"] * hours
                edges.append(distance / self.cuts["travel_kmh"][self.cuts["travel_kmh"] > 0] * HOUR)
        elif feature in (*AGES, "history_days"):
            edges += [self.cuts[name] for name in (*AGES, "history_days")]
            edges += [self.cuts["minutes_since_last"] / DAY, np.array([HOUR / DAY, 1.0])]
        return np.unique(np.concatenate(edges))

    def grid(
        self, payment: Mapping[str, Any], across: str, up: str
    ) -> tuple[Sequence[Any], Sequence[Any], np.ndarray, Scenarios]:
        """The probability for the values of two details at once, with `up` as rows."""
        columns, rows = LADDERS[across], LADDERS[up]
        x, y = np.meshgrid(_column(across, columns), _column(up, rows))
        scenarios = follow(payment, {across: x.ravel(), up: y.ravel()})
        return columns, rows, self.probability(scenarios).reshape(x.shape), scenarios

    def distance(self, feature: str, one: Any, other: Any) -> float:
        """Between two values of a detail: the part of all payments that lies between them.

        Ustun, Spangher and Liu (2019), Actionable Recourse in Linear Classification, measure
        changes this way, https://doi.org/10.1145/3287560.3287566. Two names, and a missing
        value and a known one, are as far apart as possible.
        """
        if one == other:
            return 0.0
        if feature in NAMES or one is None or other is None:
            return 1.0
        up_to = self.card.up_to(feature, np.array([one, other], dtype=np.float64))
        return float(abs(up_to[1] - up_to[0]))

    def smallest_changes(
        self,
        payment: Mapping[str, Any],
        target: int,
        most: int = 2,
        locked: Sequence[str] = (),
        holds: Callable[[Scenarios], np.ndarray] | None = None,
    ) -> Search:
        """The fewest and smallest changes that bring the score to a level, or beyond it.

        All pairs of changes are tried. Three at once are tried for the eight details that move
        the score the most. `holds` can ask for more than the level, for example that most
        versions of the scorecard agree. A set of details counts once, with its smallest
        change, and no set contains a smaller one.
        """
        now = int(level_numbers(self.card.probability(self.card.points([payment])))[0])
        lowers = target < now
        ladders = {
            name: values
            for name in FEATURES
            if name not in locked and (values := _ladder(payment, name, lowers))
        }
        found: dict[frozenset[str], Option] = {}
        for size in range(1, most + 1):
            if size == 3:
                ladders = self._strongest(payment, ladders, lowers)
            rows = [
                dict(zip(names, values, strict=True))
                for names in combinations(ladders, size)
                if not any(smaller <= set(names) for smaller in found)
                for values in product(*(ladders[name] for name in names))
            ]
            if not rows:
                break
            scenarios = follow(payment, *_columns(rows))
            probability = self.probability(scenarios)
            levels = level_numbers(probability)
            good = scenarios.possible & ((levels <= target) if lowers else (levels >= target))
            places = np.flatnonzero(good)
            if holds is not None and len(places):
                places = places[holds(_picked(scenarios, places))]
            for place in places.tolist():
                changes = rows[place]
                distance = sum(
                    self.distance(name, payment[name], value) for name, value in changes.items()
                )
                names = frozenset(changes)
                if names not in found or distance < found[names].distance:
                    found[names] = Option(
                        changes, scenarios.payment(place), float(probability[place]), distance
                    )
        parts = {name: sum(name in names for names in found) for name in FEATURES}
        return Search(
            sorted(found.values(), key=lambda one: len(one.changes) + one.distance),
            {name: number for name, number in parts.items() if number},
        )

    def _strongest(
        self, payment: Mapping[str, Any], ladders: Mapping[str, list[Any]], lowers: bool
    ) -> dict[str, list[Any]]:
        """The eight details that move the score the most, each with its four best values."""
        best: dict[str, tuple[float, list[Any]]] = {}
        for name, values in ladders.items():
            probability = self.probability(follow(payment, {name: values}))
            wanted = probability if lowers else -probability
            order = np.argsort(wanted, kind="stable")[:4].tolist()
            best[name] = (float(wanted.min()), [values[place] for place in order])
        names = sorted(best, key=lambda name: best[name][0])[:8]
        return {name: best[name][1] for name in names}


def different(options: Sequence[Option], wanted: int = 3) -> list[Option]:
    """The smallest options, each with details that the ones before it do not have."""
    left, chosen = list(options), list[Option]()
    while left and len(chosen) < wanted:
        sizes = [
            len(one.changes)
            + one.distance
            + max(
                (2 * len(one.changes.keys() & other.changes.keys()) for other in chosen), default=0
            )
            / len(one.changes)
            for one in left
        ]
        chosen.append(left.pop(int(np.argmin(sizes))))
    return chosen


def _lowest(payment: Mapping[str, Any], name: str) -> float:
    """What a payment contributes itself: its amount to the sum of the day, and a small payment
    to the number of small ones."""
    if name == "spent_24h":
        return payment["same_amount_1h"] * payment["amount"]
    if name == "small_payments_1h" and payment["amount"] <= SMALL_AMOUNT:
        return payment["same_amount_1h"]
    return 0.0


def _ladder(payment: Mapping[str, Any], name: str, lowers: bool) -> list[Any]:
    """The values of a detail that are worth a try for a lower, or a higher, score."""
    now = payment[name]
    if name in NAMES:
        return [value for value in LADDERS[name] if value != now]
    if now is None:
        # Nobody can give a card an earlier payment, or a terminal in a shop a device.
        return [MEMORY_DAYS] if name == "device_days" and payment["channel"] == "online" else []
    way = SAFER[name] if lowers else -SAFER[name]
    return [value for value in LADDERS[name] if way * (value - now) > 0]


def _column(name: str, values: Sequence[Any]) -> np.ndarray:
    return np.array(values, dtype=object if name in NAMES else np.float64)


def _columns(rows: list[dict[str, Any]]) -> tuple[dict[str, np.ndarray], dict[str, np.ndarray]]:
    """Changes as columns, and the rows for which each of them counts."""
    names = list(dict.fromkeys(name for row in rows for name in row))
    columns, by_hand = {}, {}
    for name in names:
        by_hand[name] = np.array([name in row for row in rows])
        nothing = None if name in NAMES else np.nan
        columns[name] = _column(name, [row.get(name, nothing) for row in rows])
    return columns, by_hand


def _picked(scenarios: Scenarios, places: np.ndarray) -> Scenarios:
    values = {name: column[places] for name, column in scenarios.values.items()}
    return Scenarios(values, scenarios.broken[places])
