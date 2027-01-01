"""Waits until `explain_cases` has asked the other models about each closed case.

A case gets its label as soon as a forest knows its days. One from before them stays without it.
"""

import pandas as pd

from fraud_prevention_pipeline.analysis import CLOSED_AFTER, first_day_to_count
from fraud_prevention_pipeline.stores import DAY_STARTS_AT, database

if "condition" not in globals():
    from mage_ai.data_preparation.decorators import condition


@condition
def cases_are_explained(days: pd.DataFrame, *args, **kwargs) -> bool:
    """Asked before the payments are loaded, so a run that has to wait costs nothing."""
    with database() as connection:
        closed, without_answer = connection.execute(
            """
            SELECT count(*), count(*) FILTER (WHERE c.payment_id IS NULL OR (
                c.unusual IS NULL
                AND a.event_time >= (SELECT max(first_day) FROM analysis.forests)
            ))
            FROM alerts AS a
            LEFT JOIN analysis.cases AS c USING (payment_id)
            WHERE a.detector = 'model'
              AND a.event_time >= %(first)s
              AND a.event_time
                < (SELECT max(event_time) FROM alerts) - make_interval(days => %(closed)s)
            """,
            {
                "first": first_day_to_count() + pd.Timedelta(hours=DAY_STARTS_AT),
                "closed": CLOSED_AFTER,
            },
        ).fetchone()
    return closed > 0 and without_answer == 0
