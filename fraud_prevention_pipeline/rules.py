"""Rules on the details of a payment that an analyst can read, write and test.

A rule has up to four conditions, and all of them must hold. `best_rule` finds good ones. It
starts with single conditions, keeps the best forty, and adds another condition to each of
them. The blocks that call it take the fraud that a rule covers out of the search for the next
one, so a few rules describe different kinds of fraud.

Sources:
  Clark and Niblett (1989), The CN2 Induction Algorithm, rules found one after the other with
      such a search, https://doi.org/10.1007/BF00116835
  Milo, Novgorodov and Tan (2018), Interactive Rule Refinement for Fraud Detection, where fraud
      analysts with suggested rules were faster, https://doi.org/10.5441/002/edbt.2018.24
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from math import isfinite
from typing import Any

import numpy as np

from fraud_prevention_pipeline.explanations import CHANNELS as CHANNEL_TEXTS
from fraud_prevention_pipeline.explanations import plain, value_text
from fraud_prevention_pipeline.features import CATEGORIES, CHANNELS, FEATURES, SMALL_AMOUNT

NAMES = {"channel": CHANNELS, "category": CATEGORIES}
SIGNS = (">=", "<")
LONGEST = 4
NEW = 0.001  # days. A shop, device or country below it is new.

# Limits worth a try, round enough to say aloud.
AT_LEAST: dict[str, tuple[float, ...]] = {
    "amount": (20, 50, 100, 200, 500, 1000),
    "times_usual_amount": (2, 4, 8, 16),
    "spent_24h": (100, 200, 500, 1000, 2000),
    "payments_1h": (2, 3, 4, 5),
    "payments_24h": (4, 6, 8, 11),
    "small_payments_1h": (1, 2, 3, 4),
    "same_amount_1h": (2, 3, 4, 5),
    "travel_kmh": (100, 300, 900),
    "shop_days": (7,),
    "device_days": (7,),
    "country_days": (7,),
}
BELOW: dict[str, tuple[float, ...]] = {
    "amount": (2, 5, 10),
    "minutes_since_last": (1, 5, 15, 60),
    "shop_days": (NEW, 1),
    "device_days": (NEW, 1),
    "country_days": (NEW, 1, 7),
    "category_share": (0.05, 0.1),
    "hour_share": (0.05, 0.1),
    "history_days": (1, 7),
}


@dataclass(frozen=True, slots=True)
class Condition:
    feature: str
    sign: str
    value: Any

    def holds(self, column: np.ndarray) -> np.ndarray:
        """Never for a missing value, as in SQL."""
        if self.sign == "=":
            return column == self.value
        return column >= self.value if self.sign == ">=" else column < self.value

    @property
    def text(self) -> str:
        return _text(self)


type Rule = tuple[Condition, ...]


def read(conditions: Any) -> Rule:
    """A rule from JSON. Raises a ValueError that tells an analyst what is wrong with it."""
    if not isinstance(conditions, list) or not conditions:
        raise ValueError("A rule needs a condition")
    if len(conditions) > LONGEST:
        raise ValueError(f"A rule has at most {LONGEST} conditions")
    rule = []
    for one in conditions:
        if not isinstance(one, dict) or set(one) != {"feature", "sign", "value"}:
            raise ValueError("A condition has a feature, a sign and a value")
        feature, sign, value = one["feature"], one["sign"], one["value"]
        if feature not in FEATURES:
            raise ValueError(f"No detail is called {feature}")
        if feature in NAMES:
            if sign != "=" or value not in NAMES[feature]:
                raise ValueError(f"The {feature} must be one of {', '.join(NAMES[feature])}")
        elif sign not in SIGNS:
            raise ValueError(f"The sign must be one of {', '.join(SIGNS)}")
        elif isinstance(value, bool) or not isinstance(value, (int, float)) or not _fits(value):
            raise ValueError("The value must be a number")
        rule.append(Condition(feature, sign, value))
    if len({(one.feature, one.sign) for one in rule}) < len(rule):
        raise ValueError("Two conditions say the same about one detail")
    return tuple(rule)


def _fits(value: float) -> bool:
    """False for infinity, and for a whole number in JSON with more digits than a float can hold."""
    try:
        return isfinite(value)
    except OverflowError:
        return False


def written(rule: Rule) -> list[dict[str, Any]]:
    """A rule as JSON, which `read` takes."""
    return [asdict(one) for one in rule]


def sql(rule: Rule, prefix: str = "") -> tuple[str, dict[str, Any]]:
    """A rule as a condition of a query, and its values. `read` has checked the names in it."""
    parts, values = [], {}
    for number, one in enumerate(rule):
        name = f"{prefix}value_{number}"
        parts.append(f"{one.feature} {one.sign} ${name}")
        values[name] = one.value
    return " AND ".join(parts), values


def sentence(rule: Rule) -> str:
    first, *others = [one.text for one in rule]
    texts = [first, *(one[0].lower() + one[1:] for one in others)]
    return " and ".join([", ".join(texts[:-1]), texts[-1]] if len(texts) > 1 else texts)


def holds(rule: Rule, columns: Mapping[str, np.ndarray]) -> np.ndarray:
    return np.logical_and.reduce([one.holds(columns[one.feature]) for one in rule])


def candidates(columns: Mapping[str, np.ndarray]) -> tuple[list[Condition], np.ndarray]:
    """All single conditions, and a row for each that says which payments fulfil it."""
    found = [
        Condition(feature, sign, value)
        for sign, limits in ((">=", AT_LEAST), ("<", BELOW))
        for feature, values in limits.items()
        for value in values
    ]
    found += [
        Condition(feature, "=", name)
        for feature in NAMES
        for name in sorted(set(columns[feature].tolist()) & set(NAMES[feature]))
    ]
    return found, np.array([one.holds(columns[one.feature]) for one in found])


def best_rule(
    conditions: Sequence[Condition],
    fulfilled: np.ndarray,
    values: np.ndarray,
    longest: int = 3,
    beam: int = 40,
    gain: float = 1.1,
) -> tuple[Rule, float]:
    """The rule whose payments have the largest sum of `values`, and that sum.

    The value of a payment says what it is worth to find it: the money that a stopped fraud
    saves, or what a review in vain costs, as a negative number. With 1 for a hit and -9 for a
    miss, only a rule that is right nine times out of ten is worth anything. A longer rule must
    be better by the factor `gain`. Without a rule that is worth something, it is empty.

    Most single conditions are worth nothing, and two of them together can be worth a lot. So
    the search goes on with the rules that gain much and lose little in proportion.
    """
    gains = np.maximum(values, 0).astype(np.float32)
    losses = np.maximum(-values, 0).astype(np.float32)
    best, worth = (), 0.0
    level = {(place,): rows for place, rows in enumerate(fulfilled)}
    for size in range(1, longest + 1):
        if size > 1:
            level = _longer(level, conditions, fulfilled, gains, losses)
        if not level:
            break
        won = np.array([gains[rows].sum() for rows in level.values()])
        lost = np.array([losses[rows].sum() for rows in level.values()])
        places, top = list(level), int(np.argmax(won - lost))
        if won[top] - lost[top] > worth * gain:
            best, worth = places[top], float(won[top] - lost[top])
        kept = np.argsort(-_promise(won, lost), kind="stable")[:beam].tolist()
        level = {places[one]: level[places[one]] for one in kept}
    return tuple(conditions[place] for place in best), worth


def _promise(won: np.ndarray, lost: np.ndarray) -> np.ndarray:
    return won * np.sqrt(won / np.maximum(won + lost, 1e-9))


def _longer(
    level: Mapping[tuple[int, ...], np.ndarray],
    conditions: Sequence[Condition],
    fulfilled: np.ndarray,
    gains: np.ndarray,
    losses: np.ndarray,
) -> dict[tuple[int, ...], np.ndarray]:
    """Each rule with one of the fifteen most promising conditions."""
    found: dict[tuple[int, ...], np.ndarray] = {}
    for places, rows in level.items():
        inside = np.flatnonzero(rows)
        part = fulfilled[:, inside]
        promise = _promise(part @ gains[inside], part @ losses[inside])
        known = {conditions[place].feature for place in places}
        for place in np.argsort(-promise, kind="stable")[:15].tolist():
            longer = tuple(sorted((*places, place)))
            if conditions[place].feature not in known and longer not in found:
                found[longer] = rows & fulfilled[place]
    return found


def _text(one: Condition) -> str:
    feature, value = one.feature, one.value
    if feature == "channel":
        return CHANNEL_TEXTS[value]
    if feature == "category":
        return f"The shop sells {plain(value)}"
    low = one.sign == "<"
    if feature in ("shop_days", "device_days", "country_days"):
        thing = feature.removesuffix("_days")
        if low and value <= NEW:
            return f"New {thing}"
        return f"{thing.capitalize()} known for {_days(value, low)}"
    if feature == "history_days":
        return f"Card known for {_days(value, low)}"
    if feature == "amount":
        return f"Amount {'below' if low else 'from'} {_euros(value)}"
    if feature == "spent_24h":
        return f"{_limit(_euros(value), low)} spent in 24 hours"
    if feature == "times_usual_amount":
        return f"{_limit(f'{value:g}', low)} times the usual amount"
    if feature == "travel_kmh":
        return f"{_limit(f'{value:,.0f} km/h', low)} from the payment before"
    if feature == "minutes_since_last":
        return f"{_limit(value_text(feature, value), low)} after the payment before"
    if feature in ("category_share", "hour_share"):
        what = "for such goods" if feature == "category_share" else "at this time of day"
        return f"{_limit(f'{value:.0%}', low)} of the card's payments are {what}"
    what = {
        "payments_1h": "in an hour",
        "payments_24h": "in 24 hours",
        "small_payments_1h": f"of up to €{SMALL_AMOUNT:.0f} in an hour",
        "same_amount_1h": "with the same amount in an hour",
    }[feature]
    many = "payment" if value == 1 else "payments"
    return f"{'Fewer than' if low else 'At least'} {value:g} {many} {what}"


def _limit(value: str, low: bool) -> str:
    return f"{'Less than' if low else 'At least'} {value}"


def _days(value: float, low: bool) -> str:
    return f"{'less than' if low else 'at least'} {value_text('history_days', value)}"


def _euros(value: float) -> str:
    return f"€{value:,.0f}" if value == int(value) else f"€{value:,.2f}"
