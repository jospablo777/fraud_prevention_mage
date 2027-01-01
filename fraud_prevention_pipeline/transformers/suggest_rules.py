"""Suggests rules that find reported fraud, and tests them on later days.

The rules come from the first half of the days. The second half shows if they still work, which
a rule that fits a few payments by chance does not. Three questions have answers of their own:

  review  Which payments are worth a review? A stopped fraud saves its amount and the fee. Each
          payment that a rule finds costs a review. This is the policy of the scorecard.
  sure    Which rules are right more often than wrong?
  missed  Which payments without an alert are worth a review?

As long as fraud stays as it was in the training, the third question has few answers or none:
the scorecard uses the same details under the same policy.
"""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.rules import (
    Rule,
    best_rule,
    candidates,
    holds,
    sentence,
    sql,
    written,
)
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import database, lake, query

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

MOST_RULES = 5
FEWEST_FRAUDS = 10  # that only this rule finds


@transformer
def suggest_rules(days: pd.DataFrame, payments: pd.DataFrame, *args, **kwargs) -> dict:
    """Up to five rules per question. Their counts cover every payment of the days."""
    card = current()
    middle = days.day.iloc[len(days) // 2]
    early = payments[payments.day < middle]
    columns = {name: early[name].to_numpy() for name in FEATURES}
    conditions, fulfilled = candidates(columns)
    fraud, weight = early.is_reported.to_numpy(), early.weight.to_numpy()
    passed = ~early.is_alert.to_numpy()
    saved = early.amount.to_numpy() + card.fraud_fee - card.review_cost
    genuine = np.where(fraud, 0, weight)
    questions = {
        "review": (fraud, saved, -card.review_cost * genuine),
        "sure": (fraud, np.ones(len(early)), -genuine),
        "missed": (fraud & passed, saved, -card.review_cost * genuine * passed),
    }
    found = {}
    for question, (wanted, hit, miss) in questions.items():
        left, rules = wanted.copy(), list[Rule]()
        while len(rules) < MOST_RULES:
            rule, worth = best_rule(conditions, fulfilled, np.where(left, hit, miss))
            new = left & holds(rule, columns) if rule else left & False
            if worth <= 0 or new.sum() < FEWEST_FRAUDS:
                break
            rules.append(rule)
            left &= ~new
        found[question] = {
            "fraud": int(wanted.sum()),
            "covered": int(wanted.sum() - left.sum()),
            "rules": rules,
        }
    counts = _counts(days, middle, [rule for one in found.values() for rule in one["rules"]])
    for one in found.values():
        one["rules"] = [
            {"conditions": written(rule), "text": sentence(rule), **counts.pop(0)}
            for rule in one["rules"]
        ]
    return {
        "rules": {
            "tested_from": f"{middle.date()}",
            "review_cost": card.review_cost,
            "fraud_fee": card.fraud_fee,
            "questions": found,
        }
    }


def _counts(days: pd.DataFrame, middle: pd.Timestamp, rules: list[Rule]) -> list[dict]:
    """How many payments each rule finds, in the days of the search and in those of the test."""
    if not rules:
        return []
    with database() as connection:
        reports = query(connection, "SELECT payment_id FROM fraud_reports", {})
    source = lake()
    source.register("reports", reports)
    columns, values = [], {"first": days.day.min().date(), "last": days.day.max().date()}
    for number, rule in enumerate(rules):
        text, limits = sql(rule, f"rule_{number}_")
        values |= limits
        columns += [
            f"count(*) FILTER ({text}) AS payments_{number}",
            f"count(*) FILTER ({text} AND is_fraud) AS fraud_{number}",
            f"count(*) FILTER ({text} AND NOT is_alert) AS new_payments_{number}",
            f"count(*) FILTER ({text} AND NOT is_alert AND is_fraud) AS new_fraud_{number}",
            f"coalesce(sum(amount) FILTER ({text} AND is_fraud), 0) AS amount_{number}",
            f"coalesce(sum(amount) FILTER ({text} AND NOT is_alert AND is_fraud), 0)"
            f" AS new_amount_{number}",
        ]
    table = source.execute(
        f"""
        SELECT day >= $middle AS is_test, {", ".join(columns)}
        FROM (
            SELECT *, payment_id IN (SELECT payment_id FROM reports) AS is_fraud
            FROM payments($first, $last)
        )
        GROUP BY is_test
        """,
        values | {"middle": middle.date()},
    ).df()
    parts = {row["is_test"]: row for row in table.to_dict("records")}
    names = ("payments", "fraud", "amount", "new_payments", "new_fraud", "new_amount")
    return [
        {
            when: {name: round(float(parts[is_test][f"{name}_{number}"]), 2) for name in names}
            for when, is_test in (("found", False), ("tested", True))
        }
        for number in range(len(rules))
    ]


@test
def finds_what_the_search_found(result: dict, *args) -> None:
    """The counts come from SQL and the search from NumPy, so both must read a rule alike."""
    for question, one in result["rules"]["questions"].items():
        for rule in one["rules"]:
            found = rule["found"]["new_fraud" if question == "missed" else "fraud"]
            assert found >= FEWEST_FRAUDS, f"{rule['text']} finds {found} frauds"
