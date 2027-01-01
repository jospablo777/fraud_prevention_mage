"""Writes the measurements and the verdict of each day, in one transaction."""

import pandas as pd

from fraud_prevention_pipeline.monitoring import MEASURE
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import as_json, database

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def save_verdicts(
    days: pd.DataFrame, verdicts: pd.DataFrame, *measures: pd.DataFrame, **kwargs
) -> None:
    """A second verdict on a day replaces the first one, so a run can be repeated."""
    version = current().version
    table = pd.concat(measures)[list(MEASURE)]
    rows = [
        (
            version,
            row.day.date(),
            row.monitor,
            row.subject,
            *(None if pd.isna(one) else one for one in (row.value, row.usual, row.low, row.high)),
            as_json(row.detail) if isinstance(row.detail, dict) else None,
        )
        for row in table.itertuples()
    ]
    judged = days.merge(verdicts, on="day")
    verdict_rows = [
        (
            version,
            row.day.date(),
            row.payments,
            row.reports,
            as_json(row.findings),
            as_json(row.states),
        )
        for row in judged.itertuples()
    ]
    with database() as connection, connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO monitoring.measures
                (model_version, day, monitor, subject, value, usual, low, high, detail)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (model_version, day, monitor, subject) DO UPDATE SET
                value = excluded.value, usual = excluded.usual, low = excluded.low,
                high = excluded.high, detail = excluded.detail
            """,
            rows,
        )
        cursor.executemany(
            """
            INSERT INTO monitoring.days (model_version, day, payments, reports, findings, states)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (model_version, day) DO UPDATE SET payments = excluded.payments,
                reports = excluded.reports, findings = excluded.findings,
                states = excluded.states, judged_at = now()
            """,
            verdict_rows,
        )
    print(f"{len(judged)} days up to {judged.day.max().date()}, {len(rows)} measurements")
