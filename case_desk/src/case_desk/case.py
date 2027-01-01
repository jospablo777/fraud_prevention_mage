"""Puts together what the page of a case shows, as plain sentences and numbers.

The order of the page is the order of the work: the facts, then the score, then its reasons.
Every share comes with the number of cases behind it and with its range, because 3 of 4 and 300
of 400 are not the same news.

Sources:
  Gigerenzer and Hoffrage (1995), How to Improve Bayesian Reasoning Without Instruction:
      Frequency Formats, counts such as 7 of 10, https://doi.org/10.1037/0033-295X.102.4.684
  Green and Chen (2019), The Principles and Limits of Algorithm-in-the-Loop Decision Making,
      people who decide with a score, https://doi.org/10.1145/3359152
  Staniak and Biecek (2018), Explanations of Model Predictions with live and breakDown Packages,
      the score step by step, https://doi.org/10.32614/RJ-2018-072
"""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from math import log
from typing import Any

import numpy as np

from case_desk.questions import LEVEL, TEXTS, Questions
from fraud_prevention_pipeline.explanations import (
    THEMES,
    sentence,
    usual_amount,
    value_text,
)
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.risk import chance, level, likely_share, percentage_points
from fraud_prevention_pipeline.rules import holds
from fraud_prevention_pipeline.rules import read as read_rule
from fraud_prevention_pipeline.usual import RARE, Usual

NOTED = 1.0  # percentage points from which a theme is named in the headline
DIFFERENT = 0.15  # the part of all payments between two values that a reader should see
# The themes inside a sentence, with the ending of the verb that follows.
WORDS = {
    "Amount": ("amount", "s"),
    "Pace": ("pace", "s"),
    "Place": ("place", "s"),
    "Shop and goods": ("shop and its goods", ""),
    "Device and channel": ("device and channel", ""),
    "Time and history": ("time and history", ""),
}
ORDERED = [feature for features in THEMES.values() for feature in features]

# What the label means next to the score. Two questions have two answers, which the same words
# would mix up: does it look like known fraud, and is it rare?
UNUSUAL = {
    (True, "high"): "Looks like known fraud, and it is unusual.",
    (True, "medium"): "Has some signs of fraud, and it is unusual.",
    (True, "low"): "Unusual, and unlike known fraud. The score has seen few such payments.",
    (False, "high"): "Looks like known fraud. It is not flagged as unusual.",
    (False, "medium"): "Has some signs of fraud. It is not flagged as unusual.",
    (False, "low"): "Little speaks for fraud, and it is not flagged as unusual.",
}


@dataclass(frozen=True, slots=True)
class Subject:
    """A payment with its score, from an alert or from the lake."""

    payment: dict[str, Any]
    values: dict[str, Any]
    points: dict[str, float]
    """What each detail adds to the log-odds."""
    probability: float
    loss: float
    version: str

    @classmethod
    def read(
        cls, alert: Mapping[str, Any] | None, stored: Mapping[str, Any] | None, desk: Questions
    ) -> Subject | None:
        """`alert` has the evidence of the scorecard. Without it, the lake has the details."""
        row = alert or stored
        if row is None:
            return None
        evidence = (alert or {}).get("evidence", {}).get("model")
        if evidence is None and stored is None:
            return None  # the lake has lost the payment, or does not have it yet
        values = evidence["values"] if evidence else stored["values"]
        if evidence:
            points = evidence["points"]
        else:
            [found] = desk.card.by_feature(desk.card.points([values]))
            points = dict(zip(desk.card.features, found.tolist(), strict=True))
        names = ("payment_id", "event_time", "card_id", "amount", "merchant_id", "category")
        names += ("channel", "device_id", "city", "country")
        return cls(
            {name: row[name] for name in names},
            values,
            points,
            row["probability"],
            row["expected_loss"],
            row["model_version"],
        )

    @property
    def base(self) -> float:
        """Of the average payment, in log-odds. It takes up the rounding of stored points."""
        odds = min(max(self.probability, 1e-9), 1 - 1e-9)
        return log(odds / (1 - odds)) - sum(self.points.values())

    @property
    def level(self) -> str:
        return level(self.probability).name


def details(subject: Subject, usual: Usual | None, bars: Mapping[str, Any] | None) -> list[dict]:
    """The 17 details of a payment, in the order of the themes, with what each one does."""
    points = percentage_points(subject.base, subject.points)
    found = []
    for feature in ORDERED:
        value = subject.values[feature]
        one = {
            "feature": feature,
            "value": value,
            "text": value_text(feature, value),
            "sentence": sentence(feature, subject.values),
            "points": points[feature],
            "log_odds": subject.points[feature],
        }
        if usual:
            one |= {"usual": _usual(feature, subject.values, usual)}
            one |= {"rare": _rare(feature, value, usual)}
        if bars:
            one |= _among_fraud(feature, value, bars)
        found.append(one)
    return found


def _usual(feature: str, values: Mapping[str, Any], usual: Usual) -> str:
    """What to compare a value with: the card itself for the amount, else the median payment."""
    if feature == "amount":
        return f"{value_text(feature, usual_amount(values))} for this card"
    if feature in usual.shares:
        return f"{_part(usual.shares[feature].get(values[feature], 0.0))} of payments"
    if values[feature] is None:
        return "missing"
    return value_text(feature, usual.values[feature])


def _rare(feature: str, value: Any, usual: Usual) -> str | None:
    side, share = usual.at_least(feature, value)
    if share > RARE:
        return None
    words = {"low": "a value this low", "high": "a value this high", "same": "this value"}[side]
    if share < 1e-5:
        return f"Almost no payment has {words}"
    return f"1 in {_about(1 / share)} payments has {words}"


def _among_fraud(feature: str, value: Any, bars: Mapping[str, Any]) -> dict[str, Any]:
    """The bar of a value in the chart of the detail, and how much more often fraud has it."""
    place = bar_of(feature, value, bars)
    counts = bars["details"][feature]
    fraud, payments = counts["fraud"], counts["payments"]
    other, others = payments[place] - fraud[place], sum(payments) - sum(fraud)
    if fraud[place] < 5 or other < 5:
        return {"bar": place}
    return {"bar": place, "fraud_times": (fraud[place] / sum(fraud)) / (other / others)}


def bar_of(feature: str, value: Any, bars: Mapping[str, Any]) -> int:
    """The place of a value in the counts that `count_values` of the case analysis made."""
    if feature in bars["names"]:
        names = bars["names"][feature]
        return names.index(value) if value in names else len(names)
    place = 0 if value is None else bisect_right(bars["edges"][feature], value)
    return place + (feature in bars["with_missing"] and value is not None)


def themes(found: Sequence[Mapping[str, Any]], base: float) -> list[dict[str, Any]]:
    """The details in six groups, the strongest first, and the score before and after each one.

    The same group moves a score of 50% more than one of 1%, so the steps depend on their
    order. The points of a theme do not: they are means over all orders.
    """
    by_feature = {one["feature"]: one for one in found}
    groups = [
        {
            "theme": theme,
            "points": sum(by_feature[name]["points"] for name in names),
            "log_odds": sum(by_feature[name]["log_odds"] for name in names),
        }
        for theme, names in THEMES.items()
    ]
    groups.sort(key=lambda one: -abs(one["points"]))
    reached = base
    for one in groups:
        one["from"] = float(chance(reached))
        reached += one["log_odds"]
        one["to"] = float(chance(reached))
    return groups


def headline(groups: Sequence[Mapping[str, Any]]) -> str:
    """Which themes raise and lower the score."""
    raised = [WORDS[one["theme"]] for one in groups if one["points"] >= NOTED]
    lowered = [WORDS[one["theme"]] for one in groups if one["points"] <= -NOTED]
    if not raised:
        return "No part of the payment raises the score by a whole percentage point."
    (name, ending), *others = raised
    text = f"The {name} raise{ending} it most"
    if others:
        text += f", then the {others[0][0]}"
    if lowered:
        text += f". The {lowered[0][0]} lower{lowered[0][1]} it"
    return f"{text}."


def pairs(subject: Subject, desk: Questions) -> list[dict[str, Any]]:
    """What pairs of details add beyond what each of them adds alone, the strongest first."""
    if subject.version != desk.card.version:
        return []
    [points] = desk.card.points([subject.values])
    total = desk.card.base + points.sum()
    found = [
        {
            "features": [axis.feature for axis in term.axes],
            "log_odds": float(value),
            "points": float(chance(total) - chance(total - value)),
        }
        for term, value in zip(desk.card.terms, points, strict=True)
        if len(term.axes) == 2
    ]
    return sorted(found, key=lambda one: -abs(one["log_odds"]))


def second_opinion(answer: Mapping[str, Any]) -> dict[str, Any]:
    """The answer of the other model, with its reasons in percentage points."""
    points = percentage_points(answer["base"], answer["points"])
    return {
        "probability": answer["probability"],
        "level": level(answer["probability"]).name,
        "points": points,
    }


def unusual(
    label: Mapping[str, Any] | None, subject: Subject, now: Usual | None
) -> dict[str, Any] | None:
    """The label of the isolation forest. Without a stored one, the newest forest decides."""
    if label is None:
        if now is None:
            return None
        score = float(now.score([subject.values])[0])
        label = {"label": score > now.limit, "rank": now.rank(score)}
        label["reasons"] = [
            {"feature": one.feature, "alone": one.alone, "side": side, "rare": share}
            for one in now.reasons(subject.values)
            for side, share in [now.at_least(one.feature, subject.values[one.feature])]
        ]
    reasons = [
        {
            "feature": one["feature"],
            "text": f"{sentence(one['feature'], subject.values)}. {_how_rare(one)}.",
        }
        for one in label["reasons"]
    ]
    return {
        "label": label["label"],
        "rank": label["rank"],
        "text": UNUSUAL[label["label"], subject.level],
        "reasons": reasons,
        "combined": bool(label["label"] and not reasons),
    }


def _how_rare(reason: Mapping[str, Any]) -> str:
    words = {"low": "one this low", "high": "one this high", "same": "the same"}[reason["side"]]
    if reason["rare"] < 1e-5:
        return f"Almost no payment has {words}"
    return f"1 in {_about(1 / reason['rare'])} payments has {words}"


def record(
    counts: Mapping[str, Any] | None, subject: Subject, analysis: Mapping[str, Any] | None
) -> dict[str, Any]:
    """How closed alerts ended that had the same level, and the same answers of the others."""
    if not counts:
        return {}
    same = [("level", {"level": subject.level})]
    if analysis:
        second = level(analysis["second_opinion"]["probability"]).name
        votes = sum(level(one).name == subject.level for one in analysis["versions"])
        agree = "8" if votes == 8 else "6 or 7" if votes > 5 else "5 or fewer"
        same += [
            ("second_opinion", {"level": subject.level, "second": second}),
            ("versions", {"level": subject.level, "agree": agree}),
            ("pattern", {"pattern": analysis["pattern"]}),
        ]
        if analysis["unusual"]:
            word = "unusual" if analysis["unusual"]["label"] else "not unusual"
            same.append(("unusual", {"level": subject.level, "unusual": word}))
    found = {}
    for name, wanted in same:
        row = next((one for one in counts[name] if wanted.items() <= one.items()), None)
        if row:
            low, high = likely_share(row["fraud"], row["alerts"])
            found[name] = {"alerts": row["alerts"], "fraud": row["fraud"], "range": [low, high]}
    return found


def past(
    similar: Mapping[str, Any], rows: Mapping[str, Mapping[str, Any]], subject: Subject, desk: Any
) -> dict[str, Any]:
    """The closed cases that resemble this one, and where each of them differs the most."""
    low, high = likely_share(similar["fraud"], similar["count"])

    def shown(one: Mapping[str, Any]) -> dict[str, Any] | None:
        row = rows.get(one["payment_id"])
        if row is None:
            return None
        basics = {name: value for name, value in row.items() if name not in ("values", "points")}
        best = max(row["points"], key=lambda name: row["points"][name])
        return basics | {
            "is_fraud": one["is_fraud"],
            "told_by": one["told_by"],
            "reason": sentence(best, row["values"]),
            "level": level(row["probability"]).name,
            "differs": differences(subject.values, row["values"], desk),
        }

    return {
        "count": similar["count"],
        "fraud": similar["fraud"],
        "range": [low, high],
        "probability": similar["probability"],
        "closest": [row for one in similar["closest"] if (row := shown(one))],
        "exception": next((row for one in similar["exception"] if (row := shown(one))), None),
    }


def differences(
    one: Mapping[str, Any], other: Mapping[str, Any], desk: Questions
) -> list[dict[str, Any]]:
    """The details in which two payments differ, the largest difference first."""
    distances = {name: desk.whatif.distance(name, one[name], other[name]) for name in FEATURES}
    names = sorted(distances, key=lambda name: -distances[name])
    return [
        {
            "feature": name,
            "here": value_text(name, one[name]),
            "there": value_text(name, other[name]),
        }
        for name in names
        if distances[name] >= DIFFERENT
        and value_text(name, one[name]) != value_text(name, other[name])
    ]


def rule_of_thumb(subject: Subject, facts: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """The rule about high scores that this payment fulfils, and how often it held later.

    Ribeiro et al. (2018), Anchors: High-Precision Model-Agnostic Explanations, conditions that
    nearly fix the answer of a model, https://doi.org/10.1609/aaai.v32i1.11491
    """
    if not facts or subject.level != "high":
        return None
    columns = {
        name: np.array([np.nan if value is None else value], object if name in TEXTS else float)
        for name, value in subject.values.items()
    }
    for one in facts["rules"]:
        if holds(read_rule(one["conditions"]), columns)[0]:
            return {name: one[name] for name in ("text", "payments", "high")}
    return None


def pattern(number: int | None, facts: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """The group of reported frauds that a payment resembles the most."""
    groups = facts["groups"] if facts and number is not None else []
    for one in groups:
        if one["number"] == number:
            names = ("number", "name", "payments", "cards", "is_growing", "last_week")
            return {name: one[name] for name in names}
    return None


def score(subject: Subject, desk: Questions) -> dict[str, Any]:
    """`base` is the score of an average payment, in percent as the points and the themes."""
    return {
        "probability": subject.probability,
        "level": subject.level,
        "base": float(chance(subject.base)),
        "loss": subject.loss,
        "version": subject.version,
        "is_current": subject.version == desk.card.version,
        "review_cost": desk.card.review_cost,
        "fraud_fee": desk.card.fraud_fee,
    }


def next_level(own: str) -> str:
    """Where the question "what would change it" leads: one level down, or up from the lowest."""
    names = list(LEVEL)
    return names[1] if own == names[0] else names[names.index(own) - 1]


def _part(share: float) -> str:
    return f"{share:.0%}" if share >= 0.01 else f"{share:.1%}"


def _about(number: float) -> str:
    """Two digits are enough for a number that nobody counts: 1 in 110, 1 in 2,300."""
    if number >= 100:
        size = 10 ** (len(str(int(number))) - 2)
        number = np.round(number / size) * size
    return f"{number:,.0f}"
