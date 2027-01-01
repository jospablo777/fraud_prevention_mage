"""Keeps the reference: tables on the service's volume, and one row that says it is complete."""

import duckdb
import pandas as pd

from fraud_prevention_pipeline.monitoring import folder
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import as_json, database

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

SAMPLE = 20_000  # payments with which a report of Evidently compares a day


@data_exporter
def save_reference(
    payments: pd.DataFrame, usual: pd.DataFrame, facts: dict, *args, **kwargs
) -> None:
    """The row comes last. A run that dies before it leaves files that the next one replaces."""
    version = current().version
    place = folder() / version
    place.mkdir(parents=True, exist_ok=True)
    payments.sample(min(SAMPLE, len(payments)), random_state=1).to_parquet(place / "sample.parquet")
    usual.to_parquet(place / "usual_reports.parquet")
    duckdb.sql(
        """
        SELECT merchant_id, count(*) AS payments, median(amount) AS amount,
            count(*) FILTER (channel = 'online') AS online,
            count(*) FILTER (channel = 'online' AND device_days IS NULL) AS without_device
        FROM payments
        GROUP BY merchant_id
        """
    ).write_parquet(str(place / "shops.parquet"))
    with database() as connection:
        connection.execute(
            """
            INSERT INTO monitoring.reference (model_version, first_day, last_day, facts)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (model_version) DO UPDATE SET first_day = excluded.first_day,
                last_day = excluded.last_day, facts = excluded.facts, set_at = now()
            """,
            [version, payments.day.min().date(), payments.day.max().date(), as_json(facts)],
        )
        # They compare days with the reference before.
        connection.execute("DELETE FROM monitoring.reports")
    print(f"{len(payments)} payments of {facts['days']} days are the reference of {version}")
