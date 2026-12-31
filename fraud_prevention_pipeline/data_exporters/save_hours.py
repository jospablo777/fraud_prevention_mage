"""Keeps the hours, because the lake forgets them after a month, and the changes in them."""

import pandas as pd

from fraud_prevention_pipeline.monitoring import database

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def save_hours(hours: pd.DataFrame, shifts: pd.DataFrame, *args, **kwargs) -> None:
    new = hours[hours.is_new].drop(columns=["is_new", "is_reference"])
    long = new.melt(id_vars="hour", var_name="signal").dropna()
    with database() as connection, connection.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO monitoring.hours (hour, signal, value) VALUES (%s, %s, %s)"
            " ON CONFLICT (hour, signal) DO UPDATE SET value = excluded.value",
            [(row.hour, row.signal, row.value) for row in long.itertuples()],
        )
        cursor.executemany(
            """
            INSERT INTO monitoring.shifts
                (signal, found_at, started_at, value, usual, size, is_back)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (signal, found_at) DO NOTHING
            """,
            [tuple(row) for row in shifts.itertuples(index=False)],
        )
    print(f"{len(new)} hours up to {new.hour.max()}, {len(shifts)} changes so far")
