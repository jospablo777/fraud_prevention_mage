"""Answers to "what if", in the form in which the pages show them.

A page sends the 17 details of a payment with each question, so this server keeps nothing
between two of them. The scorecard, its eight versions and the isolation forest judge the
made-up payment as they judge a real one. `whatif` of the pipeline has the method.

Sources:
  Kenny and Keane (2021), On Generating Plausible Counterfactual and Semi-Factual Explanations
      for Deep Learning, what stays the same "even if", https://arxiv.org/abs/2009.06399
  Poyiadzi et al. (2020), FACE: Feasible and Actionable Counterfactual Explanations, why a
      made-up payment should resemble real ones, https://doi.org/10.1145/3375627.3375850
  Marx, Calmon and Ustun (2020), Predictive Multiplicity in Classification, models that are as
      good and disagree about one case, https://arxiv.org/abs/1909.06677
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np

from fraud_prevention_pipeline import whatif
from fraud_prevention_pipeline.explanations import NAMES, value_text
from fraud_prevention_pipeline.features import CATEGORIES, CHANNELS, FEATURES
from fraud_prevention_pipeline.risk import LEVELS, level, level_numbers
from fraud_prevention_pipeline.scorecard import Versions, current
from fraud_prevention_pipeline.usual import RANKS, Usual
from fraud_prevention_pipeline.whatif import WhatIf, different, follow

type Payment = Mapping[str, Any]

LEVEL = {one.name: number for number, one in enumerate(LEVELS)}
TEXTS = {"channel": CHANNELS, "category": CATEGORIES}
CAN_MISS = ("minutes_since_last", "travel_kmh", "device_days")
LARGEST = 1e9

ENOUGH_VERSIONS = 6  # of eight. With fewer, the closed cases were right less often.
MOST_JUDGED = 60  # options that the forest looks at, the smallest changes first
SEEN = ((0.9, "often"), (0.99, "sometimes"), (1.0, "rarely"))
RARE = 0.99
# The part of all payments that lies outside of the range in which a curve counts.
OUTSIDE = 0.001


def checked(values: Payment) -> dict[str, Any]:
    """The details of a payment, if they can be those of one. Else an error that says why not."""
    if set(values) != set(FEATURES):
        raise ValueError("A payment needs each of its 17 details")
    for name, value in values.items():
        if name in TEXTS:
            if not isinstance(value, str):
                raise ValueError(f"{NAMES[name]} must be a name")
        elif value is None:
            if name not in CAN_MISS:
                raise ValueError(f"{NAMES[name]} cannot be missing")
        elif isinstance(value, bool) or not isinstance(value, int | float):
            raise ValueError(f"{NAMES[name]} must be a number")
        elif not 0 <= value <= LARGEST:  # also refuses NaN
            raise ValueError(f"{NAMES[name]} cannot be {value}")
    return dict(values)


class Questions:
    """`usual` is the newest forest. It is missing until the case analysis ran once."""

    def __init__(self) -> None:
        self.card = current()
        self.versions = Versions.load()
        self.whatif = WhatIf(self.card)

    def score(self, values: Payment) -> float:
        return float(self.card.probability(self.card.points([values]))[0])

    def votes(self, values: Payment) -> int:
        """How many of the eight versions give a payment the same level as their mean does."""
        levels = level_numbers(self.versions.probability([values]))
        return int((levels == LEVEL[level(self.score(values)).name]).sum())

    def if_changed(self, values: Payment, changes: Payment, usual: Usual | None) -> dict[str, Any]:
        """The score with some details changed by hand, and what each change does."""
        checked({**values, **changes})
        for name in TEXTS.keys() & changes.keys():
            if changes[name] not in TEXTS[name]:
                raise ValueError(f"{NAMES[name]} must be one of {', '.join(TEXTS[name])}")
        scenario = follow(values, {name: [value] for name, value in changes.items()})
        now = scenario.payment(0)
        answer: dict[str, Any] = {
            "was": self.score(values),
            "values": now,
            "moved": [
                _change(name, values[name], now[name])
                for name in FEATURES
                if name not in changes and _differs(name, values[name], now[name])
            ],
        }
        if not scenario.possible[0]:
            return answer | {"probability": None, "problem": self._problem(scenario, changes)}
        probability = float(self.whatif.probability(scenario)[0])
        effects = self.whatif.effects(values, changes)
        return answer | {
            "probability": probability,
            "level": level(probability).name,
            "loss": probability * (now["amount"] + self.card.fraud_fee),
            "effects": [
                _change(name, values[name], changes[name]) | {"points": points}
                for name, points in effects.items()
            ],
            "versions": self.votes(now),
            "seen": _seen(usual, [now])[0],
        }

    def _problem(self, scenario: whatif.Scenarios, changes: Payment) -> dict[str, Any]:
        """The first rule that the payment breaks, and the older of the details that clash."""
        [broken] = scenario.broken
        rule = whatif.RULES[int(np.argmax(broken))]
        parts = {name for name, _ in rule.repairs}
        return {"text": rule.text, "frees": next((one for one in changes if one in parts), None)}

    def curves(self, values: Payment, usual: Usual | None) -> dict[str, Any]:
        """The score for every value of each detail, the others as they are or moved along."""
        probability = self.score(values)
        return {
            "probability": probability,
            "level": level(probability).name,
            "details": {name: self._curve(values, name, probability, usual) for name in FEATURES},
        }

    def _curve(
        self, values: Payment, name: str, probability: float, usual: Usual | None
    ) -> dict[str, Any]:
        curve = self.whatif.curve(values, name)
        found = curve.probability
        levels = level_numbers(found)
        own, value = LEVEL[level(probability).name], values[name]
        answer = {
            "starts": [one if isinstance(one, str) else _short(one, 7) for one in curve.starts],
            "probability": [_short(one, 5) for one in found],
            "missing": curve.missing,
            "text": value_text(name, value),
        }
        if name in TEXTS:
            other = [one for one, at in zip(curve.starts, levels, strict=True) if at != own]
            return answer | {
                "alone": bool(other),
                "turns": [
                    {"value": one, "text": value_text(name, one), "level": LEVELS[at].name}
                    for one, at in zip(curve.starts, levels, strict=True)
                    if at != own and one != value
                ],
            }
        low, high = common(usual, name) if usual else whatif.RANGES[name]
        runs = _other_levels(curve, levels, own, name)
        return answer | {
            "range": whatif.RANGES[name],
            "common": [low, high],
            "alone": any(one["until"] > low and one["from"] <= high for one in runs),
            "turns": [
                one | {"rare": one["until"] <= low or one["from"] > high}
                for one in _closest(runs, value)
            ],
        }

    def smallest_changes(
        self,
        values: Payment,
        target: str,
        usual: Usual | None,
        *,
        most: int = 2,
        locked: Sequence[str] = (),
        only_realistic: bool = True,
    ) -> dict[str, Any]:
        """Up to three small sets of changes that bring the score to another level.

        Most versions of the scorecard must agree with each set. The payment that results
        must not be less usual than the real one, unless it has no label.
        """
        own = LEVEL[level(self.score(values)).name]
        if LEVEL[target] == own:
            raise ValueError(f"The score is already {target}")

        def agreeing(payments: Any) -> np.ndarray:
            levels = level_numbers(self.versions.probability(payments))
            there = levels <= LEVEL[target] if LEVEL[target] < own else levels >= LEVEL[target]
            return there.sum(axis=1)

        def holds(scenarios: whatif.Scenarios) -> np.ndarray:
            return agreeing(scenarios.values) >= ENOUGH_VERSIONS

        search = self.whatif.smallest_changes(values, LEVEL[target], most, locked, holds)
        options = search.options
        if usual and only_realistic and options:
            options = options[:MOST_JUDGED]
            limit = max(usual.limit, float(usual.score([values])[0]))
            scores = usual.score([one.payment for one in options])
            options = [one for one, score in zip(options, scores, strict=True) if score <= limit]
        chosen = different(options)
        payments = [one.payment for one in chosen]
        versions = agreeing(payments).tolist() if chosen else []
        return {
            "target": target,
            "options": [
                {
                    "changes": [
                        _change(name, values[name], value) for name, value in one.changes.items()
                    ],
                    "probability": one.probability,
                    "level": level(one.probability).name,
                    "versions": agree,
                    "seen": word,
                }
                for one, agree, word in zip(chosen, versions, _seen(usual, payments), strict=True)
            ],
            "sets": len(search.options),
            "parts": [
                {"feature": name, "sets": number}
                for name, number in sorted(search.parts.items(), key=lambda part: -part[1])
            ],
        }

    def grid(self, values: Payment, across: str, up: str, usual: Usual | None) -> dict[str, Any]:
        """The score for two details at once."""
        columns, rows, probability, scenarios = self.whatif.grid(values, across, up)
        shape = probability.shape
        possible = scenarios.possible.reshape(shape)
        rare = np.zeros(shape, bool)
        if usual:
            score = usual.score(scenarios.values)
            limit = float(np.interp(RARE, *_ranks(usual)))
            rare = (score > limit).reshape(shape)
        levels = level_numbers(probability)[possible]
        return {
            "across": [{"value": one, "text": value_text(across, one)} for one in columns],
            "up": [{"value": one, "text": value_text(up, one)} for one in rows],
            "probability": np.where(possible, np.round(probability, 4), None).tolist(),
            "rare": rare.tolist(),
            "own": [_place(columns, values[across]), _place(rows, values[up])],
            "shares": {
                one.name: float((levels == number).mean()) if len(levels) else 0.0
                for number, one in enumerate(LEVELS)
            },
        }


def common(usual: Usual, name: str) -> tuple[float, float]:
    """The range of a detail without the lowest and the highest 0.1% of the payments."""
    found, up_to = usual.arrays[f"{name}_values"], usual.arrays[f"{name}_up_to"]
    last = len(found) - 1
    low = int(np.searchsorted(up_to, OUTSIDE * up_to[-1], side="right"))
    high = int(np.searchsorted(up_to, (1 - OUTSIDE) * up_to[-1], side="left"))
    return float(found[min(low, last)]), float(found[min(high, last)])


def _other_levels(
    curve: whatif.Curve, levels: np.ndarray, own: int, name: str
) -> list[dict[str, Any]]:
    """The stretches of a detail in which the payment has another level than its own.

    A score near a limit crosses it for a moment here and there. A stretch whose two ends read
    the same, such as 7 days to 7 days, says nothing that a person could use.
    """
    low, high = float(curve.starts[0]), whatif.RANGES[name][1]
    edges = np.flatnonzero(np.diff(levels)) + 1
    firsts = [0, *edges.tolist()]
    lasts = [*edges.tolist(), len(levels)]
    found = []
    for first, last in zip(firsts, lasts, strict=True):
        start = float(curve.starts[first])
        end = float(curve.starts[last]) if last < len(levels) else high
        if levels[first] == own or start >= high:
            continue
        one = {"from": start, "until": min(end, high), "level": LEVELS[levels[first]].name}
        one |= {"to_low": start == low, "to_high": end >= high}
        if where := _where(name, one):
            found.append(one | {"where": where})
    return found


def _where(name: str, stretch: Mapping[str, Any]) -> str | None:
    """A stretch in words. Its end does not belong to it, which matters for a count."""
    start, end = value_text(name, stretch["from"]), value_text(name, stretch["until"])
    if name in whatif.COUNTS and not stretch["to_low"] and not stretch["to_high"]:
        last = value_text(name, stretch["until"] - 1)
        return f"Only with {start}" if last == start else f"Only from {start} to {last}"
    if start == end:
        return None
    if stretch["to_low"]:
        return f"Below {end}"
    return f"From {start}" if stretch["to_high"] else f"Only between {start} and {end}"


def _closest(runs: Sequence[dict[str, Any]], value: float | None) -> list[dict[str, Any]]:
    """Of these stretches, the last one below a value and the first one above it.

    A detail without a value is close to none of them, so the two lowest ones have to do.
    """
    if value is None:
        return list(runs[:2])
    below = [one for one in runs if one["until"] <= value]
    above = [one for one in runs if one["from"] > value]
    return [*below[-1:], *above[:1]]


def _short(value: float, digits: int) -> float:
    """All digits would double the length of an answer. Seven are enough for €12,345.67."""
    return float(f"{value:.{digits}g}")


def _change(name: str, was: Any, now: Any) -> dict[str, Any]:
    return {
        "feature": name,
        "value": now,
        "was": value_text(name, was),
        "now": value_text(name, now),
    }


def _differs(name: str, was: Any, now: Any) -> bool:
    """A difference that a reader can see."""
    return value_text(name, was) != value_text(name, now)


def _seen(usual: Usual | None, payments: Sequence[Payment]) -> list[str | None]:
    """How often payments as unusual as these occur."""
    if usual is None or not payments:
        return [None] * len(payments)
    ranks = [usual.rank(score) for score in usual.score(payments)]
    return [next(word for limit, word in SEEN if rank <= limit) for rank in ranks]


def _ranks(usual: Usual) -> tuple[np.ndarray, np.ndarray]:
    return RANKS, usual.arrays["scores"]


def _place(ladder: Sequence[Any], value: Any) -> int | None:
    """The step of a ladder that is closest to a value. None for no value or an unknown name."""
    if value is None:
        return None
    if isinstance(value, str):
        return ladder.index(value) if value in ladder else None
    return int(np.argmin(np.abs(np.array(ladder, dtype=np.float64) - value)))
