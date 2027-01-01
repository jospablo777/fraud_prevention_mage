"""Short rules that nearly always lead to a high score.

Ribeiro, Singh and Guestrin (2018) call them anchors: as long as the conditions hold, the other
details of a payment hardly matter, https://doi.org/10.1609/aaai.v32i1.11491. People who read
them foresaw more answers of a model than people who read weights.
"""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.risk import LEVELS
from fraud_prevention_pipeline.rules import best_rule, candidates, holds, sentence, written
from fraud_prevention_pipeline.stores import SCORE

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

RIGHT = 0.8  # of the payments under a rule must have a high score
MOST_RULES = 5
FEWEST = 15  # payments with a high score that only this rule covers


@transformer
def find_rules_of_thumb(days: pd.DataFrame, payments: pd.DataFrame, *args, **kwargs) -> dict:
    """Found on the first half of the days and counted on the second one."""
    is_early = (payments.day < days.day.iloc[len(days) // 2]).to_numpy()
    early, late = payments[is_early], payments[~is_early]
    columns = {name: early[name].to_numpy() for name in FEATURES}
    high = (early[SCORE] >= LEVELS[-1].start).to_numpy()
    conditions, fulfilled = candidates(columns)
    miss = -RIGHT / (1 - RIGHT) * np.where(high, 0, early.weight)
    left, rules = high.copy(), []
    while len(rules) < MOST_RULES:
        rule, worth = best_rule(conditions, fulfilled, np.where(left, 1, miss))
        new = left & holds(rule, columns) if rule else left & False
        if worth <= 0 or new.sum() < FEWEST:
            break
        left &= ~new
        under = late[holds(rule, {name: late[name].to_numpy() for name in FEATURES})]
        rules.append(
            {
                "conditions": written(rule),
                "text": sentence(rule),
                "payments": round(float(under.weight.sum())),
                "high": int((under[SCORE] >= LEVELS[-1].start).sum()),
                "fraud": int(under.is_reported.sum()),
            }
        )
    return {
        "rules_of_thumb": {
            "tested_from": f"{late.day.min().date()}",
            "high": int((late[SCORE] >= LEVELS[-1].start).sum()),
            "covered": round(float(1 - left.sum() / max(high.sum(), 1)), 3),
            "rules": rules,
        }
    }


@test
def keeps_its_word_on_later_days(found: dict, *args) -> None:
    weak = [
        rule["text"]
        for rule in found["rules_of_thumb"]["rules"]
        if rule["high"] < 0.5 * rule["payments"]
    ]
    assert not weak, f"On later days, fewer than half of the payments were high: {weak}"
