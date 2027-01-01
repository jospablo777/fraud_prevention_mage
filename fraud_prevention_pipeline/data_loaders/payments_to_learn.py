"""A sample of the payments of some days, and all of those that matter the most."""

import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.stores import SCORE, database, lake, query

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

SUSPICIOUS = 0.002  # About three payments in 100 have this probability of fraud, or a higher one.


@data_loader
def payments_to_learn(days: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """Every reported or suspicious payment, and about `sample` of all payments.

    A payment that arrived twice comes once. The monitoring tells people about the copies.

    `weight` says how many payments of the bank a row stands for, so sums over the rows are
    sums over all payments. A rule that is right most of the time matches few genuine ones, and
    a plain sample would hold almost none of them. `is_sampled` marks a plain sample.

    The rows come in a fixed order, also those of the same millisecond. The forest draws rows
    by their place, and with another order it labels a few other payments.
    """
    share = min(1.0, int(kwargs["sample"]) / int(days.payments.sum()))
    with database() as connection:
        reports = query(connection, "SELECT payment_id, reported_at FROM fraud_reports", {})
    payments = lake()
    payments.register("reports", reports)
    return payments.execute(
        f"""
        SELECT payment_id, day::TIMESTAMP AS day, event_time, card_id, country, is_alert, {SCORE},
            {", ".join(FEATURES)}, reported_at, reported_at IS NOT NULL AS is_reported,
            hash(payment_id) % 1_000_000 < $share * 1_000_000 AS is_sampled,
            if(is_reported OR {SCORE} >= {SUSPICIOUS}, 1, 1 / $share) AS weight
        FROM payments($first, $last)
        LEFT JOIN reports USING (payment_id)
        WHERE is_sampled OR weight = 1
        QUALIFY row_number() OVER (PARTITION BY payment_id ORDER BY event_time) = 1
        ORDER BY event_time, payment_id
        """,
        {"first": days.day.min().date(), "last": days.day.max().date(), "share": share},
    ).df()


@test
def has_a_payment_once(payments: pd.DataFrame, *args) -> None:
    repeated = payments.payment_id[payments.payment_id.duplicated()].tolist()
    assert not repeated, f"{len(repeated)} payments come twice, such as {repeated[:3]}"
