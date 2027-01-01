"""Writes the explanations of the alerts, one row per payment."""

import pandas as pd

from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import database

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def save_cases(alerts: pd.DataFrame, *answers: pd.DataFrame, **kwargs) -> None:
    """A case that comes again gets new answers, but it keeps its first label.

    The label compares a payment with the two weeks around it. The same payment would sometimes
    be unusual on one day and not on the next one, and nobody could work with that.
    """
    table = alerts[["payment_id", "event_time"]]
    for one in answers:
        table = table.merge(one.drop(columns=["probability", "gap"], errors="ignore"))
    table = table.astype(object).where(table.notna(), None)
    with database() as connection, connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO analysis.cases AS known (payment_id, event_time, model_version, unusual,
                second_opinion, versions, similar_cases, pattern, compared_until)
            VALUES (%(payment_id)s, %(event_time)s, %(version)s, %(unusual)s, %(second_opinion)s,
                %(versions)s, %(similar_cases)s, %(pattern)s, %(compared_until)s)
            ON CONFLICT (payment_id) DO UPDATE SET
                model_version = excluded.model_version,
                unusual = coalesce(known.unusual, excluded.unusual),
                second_opinion = excluded.second_opinion, versions = excluded.versions,
                similar_cases = excluded.similar_cases, pattern = excluded.pattern,
                compared_until = excluded.compared_until, explained_at = now()
            """,
            [row | {"version": current().version} for row in table.to_dict("records")],
        )
    print(f"{len(table)} alerts up to {table.event_time.max()}")
