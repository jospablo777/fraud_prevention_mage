"""Rules must mean the same in Python, in SQL and to the analyst who reads them."""

import duckdb
import numpy as np
import pandas as pd
import pytest

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.rules import (
    Condition,
    best_rule,
    candidates,
    holds,
    read,
    sentence,
    sql,
    written,
)


@pytest.fixture(scope="module")
def columns() -> dict[str, np.ndarray]:
    chance = np.random.default_rng(3)
    numbers = {name: chance.gamma(1.0, 5.0, 3000).round(2) for name in FEATURES}
    numbers["device_days"][::3] = np.nan
    return numbers | {
        "channel": chance.choice(["online", "chip"], 3000).astype(object),
        "category": chance.choice(["travel", "groceries"], 3000).astype(object),
    }


def test_python_and_sql_read_a_rule_alike(columns) -> None:
    payments = pd.DataFrame(columns)  # noqa: F841, DuckDB finds it by its name
    for conditions in (
        [{"feature": "amount", "sign": ">=", "value": 7}],
        [{"feature": "device_days", "sign": "<", "value": 4.5}],
        [
            {"feature": "channel", "sign": "=", "value": "online"},
            {"feature": "amount", "sign": ">=", "value": 2},
            {"feature": "amount", "sign": "<", "value": 9.5},
        ],
    ):
        rule = read(conditions)
        text, values = sql(rule)
        [[found]] = duckdb.execute(f"SELECT count(*) FROM payments WHERE {text}", values).fetchall()
        assert found == holds(rule, columns).sum() > 0
        assert written(rule) == conditions


@pytest.mark.parametrize(
    ("conditions", "problem"),
    [
        ([], "needs a condition"),
        ("amount >= 5", "needs a condition"),
        ([{"feature": "amount", "sign": ">=", "value": 1}] * 5, "at most 4"),
        ([{"feature": "amount"}], "a feature, a sign and a value"),
        ([{"feature": "amount; DROP", "sign": "<", "value": 1}], "No detail"),
        ([{"feature": "amount", "sign": "; --", "value": 1}], "sign must be"),
        ([{"feature": "amount", "sign": "=", "value": 1}], "sign must be"),
        ([{"feature": "amount", "sign": "<", "value": "1"}], "must be a number"),
        ([{"feature": "amount", "sign": "<", "value": True}], "must be a number"),
        ([{"feature": "amount", "sign": "<", "value": float("nan")}], "must be a number"),
        ([{"feature": "amount", "sign": "<", "value": 10**400}], "must be a number"),
        ([{"feature": "channel", "sign": "=", "value": "letter"}], "must be one of chip"),
        ([{"feature": "channel", "sign": "<", "value": "chip"}], "must be one of chip"),
        ([{"feature": "amount", "sign": "<", "value": 1}] * 2, "say the same"),
    ],
)
def test_a_broken_rule_is_refused(conditions, problem) -> None:
    with pytest.raises(ValueError, match=problem):
        read(conditions)


def test_rules_read_like_sentences() -> None:
    def says(feature: str, sign: str, value) -> str:
        return Condition(feature, sign, value).text

    assert says("amount", ">=", 200) == "Amount from €200"
    assert says("amount", "<", 9.5) == "Amount below €9.50"
    assert says("times_usual_amount", ">=", 4) == "At least 4 times the usual amount"
    assert says("small_payments_1h", ">=", 1) == "At least 1 payment of up to €2 in an hour"
    assert says("payments_24h", "<", 4) == "Fewer than 4 payments in 24 hours"
    assert says("minutes_since_last", "<", 15) == "Less than 15 minutes after the payment before"
    assert says("country_days", "<", 0.001) == "New country"
    assert says("device_days", "<", 1) == "Device known for less than 1 day"
    assert says("shop_days", ">=", 7) == "Shop known for at least 7 days"
    assert says("hour_share", "<", 0.05) == (
        "Less than 5% of the card's payments are at this time of day"
    )
    assert says("category", "=", "digital_goods") == "The shop sells digital goods"
    rule = (
        Condition("country_days", "<", 0.001),
        Condition("device_days", "<", 1),
        Condition("channel", "=", "online"),
    )
    assert sentence(rule) == "New country, device known for less than 1 day and online payment"
    assert sentence(rule[:1]) == "New country"


def test_the_search_finds_a_rule_that_needs_two_conditions(columns) -> None:
    """Alone, each of both conditions is wrong most of the time."""
    wanted = (columns["amount"] >= 10) & (columns["channel"] == "online")
    conditions, fulfilled = candidates(columns | {"amount": columns["amount"] * 10})
    rule, worth = best_rule(conditions, fulfilled, np.where(wanted, 1.0, -9.0))
    assert set(rule) == {Condition("amount", ">=", 100), Condition("channel", "=", "online")}
    assert worth == wanted.sum()


def test_without_a_good_rule_there_is_none(columns) -> None:
    conditions, fulfilled = candidates(columns)
    chance = np.random.default_rng(0).random(3000) < 0.02
    assert best_rule(conditions, fulfilled, np.where(chance, 1.0, -9.0)) == ((), 0.0)
