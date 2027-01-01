"""Alerts of the scorecard whose outcome is known."""

import pandas as pd

from fraud_prevention_pipeline.analysis import CLOSED_AFTER, first_day_to_count
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.stores import DAY_STARTS_AT, NUMBERS, database, query

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

DAYS = 28


@data_loader
def closed_cases(*args, **kwargs) -> pd.DataFrame:
    """Four weeks of alerts that are at least a week old.

    `told_by` says how the bank knows: the cardholder reported the payment, an analyst decided,
    or nobody said anything for a week. Younger alerts stay out, also the reported ones. Fraud
    gets reported before the silence about the others counts, so the youngest outcomes would
    nearly all be fraud.

    A quarter of the frauds is reported later or never. Counts of fraud are a little too low.
    """
    with database() as connection:
        found = query(
            connection,
            """
            WITH newest AS (SELECT max(event_time) AS time FROM alerts)
            SELECT payment_id, a.card_id, a.event_time, a.country,
                a.fraud_probability AS probability, a.evidence -> 'values' AS values,
                CASE WHEN f.reported_at IS NOT NULL THEN 'cardholder'
                     WHEN latest.decision IS NOT NULL THEN 'analyst'
                     ELSE 'silence' END AS told_by,
                f.reported_at IS NOT NULL
                    OR coalesce(latest.decision = 'fraud', false) AS is_fraud
            FROM alerts AS a
            LEFT JOIN fraud_reports AS f USING (payment_id)
            LEFT JOIN LATERAL (
                SELECT r.decision
                FROM reviews AS r
                WHERE r.payment_id = a.payment_id
                ORDER BY r.decided_at DESC, r.review_id DESC
                LIMIT 1
            ) AS latest ON true
            WHERE a.detector = 'model'
              AND a.event_time >= %(first)s
              AND a.event_time >= (SELECT time FROM newest) - make_interval(days => %(oldest)s)
              AND a.event_time < (SELECT time FROM newest) - make_interval(days => %(closed)s)
            ORDER BY a.event_time, payment_id
            """,
            {
                "first": first_day_to_count() + pd.Timedelta(hours=DAY_STARTS_AT),
                "oldest": CLOSED_AFTER + DAYS,
                "closed": CLOSED_AFTER,
            },
        )
    values = pd.DataFrame(found.pop("values").tolist(), columns=list(FEATURES))
    return pd.concat([found, values], axis=1).astype(dict.fromkeys(NUMBERS, "float64"))


@test
def has_a_payment_once(closed: pd.DataFrame, *args) -> None:
    repeated = closed.payment_id[closed.payment_id.duplicated()].tolist()
    assert not repeated, f"{len(repeated)} payments come twice, such as {repeated[:3]}"
