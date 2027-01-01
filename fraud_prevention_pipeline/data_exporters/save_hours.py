"""Keeps the hours, because the lake forgets them after a month, and the changes in them."""

import pandas as pd

from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import database

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def save_hours(hours: pd.DataFrame, shifts: pd.DataFrame, *args, **kwargs) -> None:
    """Replaces the changes of level, because each run finds all of them again.

    One is sure when the run before had found it with the same value. The first look may have
    come while the stream was catching up, with a part of the payments.
    """
    version = current().version
    new = hours[hours.is_new].drop(columns=["is_new", "is_reference"])
    long = new.melt(id_vars="hour", var_name="signal").dropna()
    times = ["found_at", "started_at"]
    shifts = shifts.assign(**{name: pd.to_datetime(shifts[name], utc=True) for name in times})
    with database() as connection, connection.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO monitoring.hours (model_version, hour, signal, value)"
            " VALUES (%s, %s, %s, %s)"
            " ON CONFLICT (model_version, hour, signal) DO UPDATE SET value = excluded.value",
            [(version, row.hour, row.signal, row.value) for row in long.itertuples()],
        )
        known = set(
            cursor.execute(
                "DELETE FROM monitoring.shifts WHERE model_version = %s"
                " RETURNING signal, found_at, started_at, value",
                [version],
            ).fetchall()
        )
        cursor.executemany(
            """
            INSERT INTO monitoring.shifts
                (model_version, signal, found_at, started_at, value, usual, size, is_back, is_sure)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [
                (version, *row, (row.signal, row.found_at, row.started_at, row.value) in known)
                for row in shifts.itertuples(index=False)
            ],
        )
    print(f"{len(new)} hours counted, {len(shifts)} changes so far")
