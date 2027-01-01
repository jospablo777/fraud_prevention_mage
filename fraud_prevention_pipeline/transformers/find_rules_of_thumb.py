"""Short rules that nearly always lead to a high score.

Ribeiro, Singh and Guestrin (2018) call them anchors: as long as the conditions hold, the other
details of a payment hardly matter, https://doi.org/10.1609/aaai.v32i1.11491. People who read
them foresaw more answers of a model than people who read weights.
"""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.risk import LEVELS
from fraud_prevention_pipeline.rules import (
    Rule,
    best_rule,
    candidates,
    holds,
    sentence,
    written,
)
from fraud_prevention_pipeline.stores import SCORE

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

RIGHT = 0.8  # of the payments under a rule must have a high score
HOLDS = 0.5  # the same on the later days. Below it a rule is left out.
MOST_RULES = 5
FEWEST = 15  # payments with a high score that only this rule covers


@transformer
def find_rules_of_thumb(days: pd.DataFrame, payments: pd.DataFrame, *args, **kwargs) -> dict:
    """Found on the first half of the days and counted on the second one.

    A rule can fit the first half by chance, and thieves change their ways. So a rule stays only
    if more than half of the later payments under it have a high score.
    """
    middle = days.day.iloc[len(days) // 2]
    early, late = payments[payments.day < middle], payments[payments.day >= middle]
    found = _rules(early)
    columns, high = _columns(late), _is_high(late)
    weight, is_reported = late.weight.to_numpy(), late.is_reported.to_numpy()
    rules, covered = [], np.zeros(len(late), dtype=bool)
    for rule in found:
        under = holds(rule, columns)
        if (high & under).sum() <= HOLDS * weight[under].sum():
            continue
        covered |= high & under
        rules.append(
            {
                "conditions": written(rule),
                "text": sentence(rule),
                "payments": round(float(weight[under].sum())),
                "high": int((high & under).sum()),
                "fraud": int((is_reported & under).sum()),
            }
        )
    return {
        "rules_of_thumb": {
            "tested_from": f"{middle.date()}",
            "high": int(high.sum()),
            "covered": round(float(covered.sum() / max(high.sum(), 1)), 3),
            "left_out": len(found) - len(rules),
            "rules": rules,
        }
    }


def _rules(payments: pd.DataFrame) -> list[Rule]:
    """Each one covers payments with a high score that the rules before it have missed."""
    columns, left = _columns(payments), _is_high(payments)
    conditions, fulfilled = candidates(columns)
    miss = -RIGHT / (1 - RIGHT) * np.where(left, 0, payments.weight)
    rules = list[Rule]()
    while len(rules) < MOST_RULES:
        rule, worth = best_rule(conditions, fulfilled, np.where(left, 1, miss))
        new = left & holds(rule, columns) if rule else left & False
        if worth <= 0 or new.sum() < FEWEST:
            break
        rules.append(rule)
        left = left & ~new
    return rules


def _columns(payments: pd.DataFrame) -> dict[str, np.ndarray]:
    return {name: payments[name].to_numpy() for name in FEATURES}


def _is_high(payments: pd.DataFrame) -> np.ndarray:
    return (payments[SCORE] >= LEVELS[-1].start).to_numpy()


@test
def keeps_its_word_on_later_days(found: dict, *args) -> None:
    weak = [
        rule["text"]
        for rule in found["rules_of_thumb"]["rules"]
        if rule["high"] < HOLDS * rule["payments"]
    ]
    assert not weak, f"On later days, fewer than half of the payments were high: {weak}"
