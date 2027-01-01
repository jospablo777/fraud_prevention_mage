"""Keeps the forest of the newest days. The facts that `save_facts` writes come after it."""

import pandas as pd

from fraud_prevention_pipeline.stores import database

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

FORESTS = 3  # A reader that has just asked for the newest one may still load the one before.


@data_exporter
def save_forest(days: pd.DataFrame, fitted: dict, *args, **kwargs) -> None:
    """A second run for the same day replaces the forest of the first one."""
    first, last = days.day.min().date(), days.day.max().date()
    with database() as connection:
        connection.execute(
            """
            INSERT INTO analysis.forests (last_day, first_day, payments, file)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (last_day) DO UPDATE SET first_day = excluded.first_day,
                payments = excluded.payments, file = excluded.file, learned_at = now()
            """,
            [last, first, fitted["payments"], fitted["file"]],
        )
        connection.execute(
            "DELETE FROM analysis.forests WHERE last_day NOT IN"
            " (SELECT last_day FROM analysis.forests ORDER BY last_day DESC LIMIT %s)",
            [FORESTS],
        )
    print(f"{fitted['payments']} payments from {first} to {last} say what is usual")
