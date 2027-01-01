"""Payments with an alert that wait for an explanation."""

import pandas as pd

from fraud_prevention_pipeline.analysis import TABLES
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.stores import (
    DAY_STARTS_AT,
    NUMBERS,
    database,
    lake,
    lake_is_ready,
    query,
)
from fraud_prevention_pipeline.usual import DAYS_AFTER

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

LOCK = 7_003
COLUMNS = ["payment_id", "event_time", "card_id", "probability", *FEATURES]


@data_loader
def alerts_to_explain(*args, **kwargs) -> pd.DataFrame:
    """The newest ones first, `most_cases` of them at once.

    An open case comes again once a day, when other cases have closed and the patterns are new.
    A case without a label comes again as soon as a forest knows its days, and one that closed
    before the patterns knew its day as soon as they do. At the start the simulator sends six
    weeks in two minutes, so there are many of both.

    Only the scorecard's alerts carry the details of the payment. The others need the lake and
    stay out once it has dropped their date.
    """
    [stored_from] = lake().execute("SELECT first_date()").fetchone() if lake_is_ready() else [None]
    with database() as connection:
        connection.execute("SELECT pg_advisory_xact_lock(%s)", [LOCK])
        connection.execute(TABLES)
        found = query(
            connection,
            """
            WITH newest AS (SELECT max(event_time) AS time FROM alerts),
            learned AS (SELECT max(last_day) AS day FROM analysis.facts WHERE name = 'patterns'),
            forest AS (
                SELECT max(first_day) AS first_day, max(last_day) AS last_day FROM analysis.forests
            ),
            flagged AS (
                SELECT payment_id, min(event_time) AS event_time, min(card_id) AS card_id,
                    max(fraud_probability) AS probability,
                    jsonb_object_agg(detector, evidence) -> 'model' -> 'values' AS values,
                    min(event_time) > (SELECT time FROM newest) - interval '7 days' AS is_recent,
                    (min(event_time) - make_interval(hours => %(starts)s))::date AS day
                FROM alerts
                GROUP BY payment_id
            )
            SELECT payment_id, flagged.event_time, card_id, probability, values
            FROM flagged
            CROSS JOIN learned
            CROSS JOIN forest
            LEFT JOIN analysis.cases AS known USING (payment_id)
            WHERE (values IS NOT NULL OR flagged.event_time >= %(stored_from)s)
              AND (
                known.payment_id IS NULL
                OR (is_recent AND compared_until IS DISTINCT FROM learned.day)
                OR (flagged.day <= learned.day AND coalesce(compared_until < flagged.day, true))
                OR (unusual IS NULL AND flagged.event_time >= forest.first_day
                    AND flagged.event_time < forest.last_day + 1 + %(days_after)s)
              )
            ORDER BY flagged.event_time DESC, payment_id
            LIMIT %(most)s
            """,
            {
                "most": int(kwargs["most_cases"]),
                "starts": DAY_STARTS_AT,
                "stored_from": stored_from,
                "days_after": DAYS_AFTER,
            },
        )
    values = pd.DataFrame(found.pop("values").map(lambda one: one or {}).tolist())
    found = pd.concat([found, values.reindex(columns=FEATURES)], axis=1)
    found = _from_the_lake(found).dropna(subset="channel").reset_index(drop=True)
    return found[COLUMNS].astype(dict.fromkeys(NUMBERS, "float64"))


def _from_the_lake(found: pd.DataFrame) -> pd.DataFrame:
    """Adds the details of payments that only the rule against bots has flagged.

    Its alerts tell about the device. A payment that the lake does not have yet stays empty, and
    the next run asks again.
    """
    bare = found[found.channel.isna()]
    if bare.empty:
        return found
    days = bare.event_time.dt.tz_convert("UTC").dt.date
    payments = lake()
    payments.register("bare", bare[["payment_id"]])
    details = payments.execute(
        f"""
        SELECT payment_id, {", ".join(FEATURES)}
        FROM payments($first, $last)
        WHERE payment_id IN (SELECT payment_id FROM bare)
        QUALIFY row_number() OVER (PARTITION BY payment_id ORDER BY event_time) = 1
        """,
        {"first": days.min() - pd.Timedelta(days=1), "last": days.max()},
    ).df()
    known = found[found.channel.notna()]
    added = bare.drop(columns=list(FEATURES)).merge(details, on="payment_id")
    return pd.concat([known, added]) if len(known) else added


@test
def has_a_payment_once(alerts: pd.DataFrame, *args) -> None:
    repeated = alerts.payment_id[alerts.payment_id.duplicated()].tolist()
    assert not repeated, f"{len(repeated)} payments come twice, such as {repeated[:3]}"


@test
def knows_the_details(alerts: pd.DataFrame, *args) -> None:
    missing = alerts[["amount", "channel", "category", "payments_24h"]].isna().any(axis=1)
    some = alerts.payment_id[missing].head(3).tolist()
    assert not missing.any(), f"{missing.sum()} payments lack details, such as {some}"
