"""The payments of the reference, with the score that this scorecard gives them."""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.monitoring import (
    DAY_STARTS_AT,
    NUMBERS,
    SCORE,
    TEXTS,
    database,
    lake,
    query,
)
from fraud_prevention_pipeline.scorecard import current

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def reference_payments(days: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """Scores the payments again: an older scorecard may have scored them in the stream.

    `is_reported` says whether the bank knew of a fraud at the end of the reference.
    """
    first, last = days.day.min().date(), days.day.max().date()
    with database() as connection:
        reports = query(
            connection,
            "SELECT payment_id FROM fraud_reports"
            " WHERE reported_at - make_interval(hours => %(starts)s) < %(last)s::date + 1",
            {"last": last, "starts": DAY_STARTS_AT},
        )
    payments = lake()
    payments.register("reports", reports)
    numbers = ", ".join(f"{name}::FLOAT AS {name}" for name in NUMBERS)
    table = payments.execute(
        f"""
        SELECT day, event_time::TIMESTAMP - INTERVAL {DAY_STARTS_AT} HOUR AS bank_time,
            card_id, merchant_id, {", ".join(TEXTS)}, {numbers},
            payment_id IN (SELECT payment_id FROM reports) AS is_reported
        FROM payments($first, $last)
        ORDER BY event_time
        """,
        {"first": first, "last": last},
    ).df()
    card = current()
    parts = [
        card.probability(card.points({name: rows[name].to_numpy() for name in FEATURES}))
        for _, rows in table.groupby("day")  # a day at a time takes 10 MB of points
    ]
    table[SCORE] = np.concatenate(parts).round(6).astype("float32")
    table["is_alert"] = table[SCORE] * (table.amount + card.fraud_fee) > card.review_cost
    names = [*TEXTS, "card_id", "merchant_id"]
    return table.astype(dict.fromkeys(names, "category"))


@test
def has_every_payment_of_the_days(payments: pd.DataFrame, *args) -> None:
    counts = payments.groupby("day").size()
    assert counts.min() > 0.5 * counts.median(), f"A day has {counts.min()} payments only"


@test
def knows_some_fraud(payments: pd.DataFrame, *args) -> None:
    """Without reports nobody can say what is usual."""
    assert payments.is_reported.sum() >= 50, f"{payments.is_reported.sum()} reported payments"


@test
def raises_alerts(payments: pd.DataFrame, *args) -> None:
    share = payments.is_alert.mean()
    assert 0 < share < 0.05, f"{share:.2%} of the payments have an alert"
