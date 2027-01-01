"""What the bank looks like from hour to hour. A verdict per day would notice a fault late."""

import duckdb
import numpy as np
import pandas as pd

from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import (
    DAY_STARTS_AT,
    SCORE,
    database,
    lake,
    lake_is_ready,
    query,
)

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

MINUTES_LATE = 10  # An hour is over when it is so many minutes later at the bank.
SMALLEST = 1e-6  # The stream keeps six decimals of a score, and the log-odds of 0 are infinite.


@data_loader
def hours_so_far(*args, **kwargs) -> pd.DataFrame:
    """One row per hour since the start of the reference. `is_new` marks those to store: hours
    without a row in the database, or with another number of payments than it knows.

    While the stream catches up, one partition of Kafka reaches the lake later than another. It
    was 18 hours after a pause of 30 days. So each run counts the payments of all hours.

    Empty if there is none to store, unless a change of level waits for a second look.

    `amount` is the geometric mean and `score` the mean of the log-odds, because a few large
    payments or a few likely frauds would rule any other mean.
    """
    nothing = pd.DataFrame({"hour": pd.Series(dtype="datetime64[us]"), "is_new": []})
    version = {"version": current().version}
    with database() as connection:
        [exists] = connection.execute("SELECT to_regclass('monitoring.reference')").fetchone()
        reference = (
            exists
            and connection.execute(
                "SELECT first_day, last_day FROM monitoring.reference"
                " WHERE model_version = %(version)s",
                version,
            ).fetchone()
        )
        if not reference or not lake_is_ready():
            return nothing
        stored = query(
            connection,
            "SELECT hour, signal, value FROM monitoring.hours WHERE model_version = %(version)s",
            version,
        )
        [unsure] = connection.execute(
            "SELECT count(*) FROM monitoring.shifts"
            " WHERE model_version = %(version)s AND NOT is_sure",
            version,
        ).fetchone()
    first, last = (pd.Timestamp(day) + pd.Timedelta(hours=DAY_STARTS_AT) for day in reference)
    stored["hour"] = pd.to_datetime(stored.hour).dt.tz_localize(None)
    stored = stored[stored.hour >= first].pivot(index="hour", columns="signal", values="value")
    payments = lake()
    counted = payments.execute(
        f"""
        SELECT date_trunc('hour', event_time)::TIMESTAMP AS hour, count(*) AS payments
        FROM payments($first, DATE '9999-12-30')
        GROUP BY ALL
        HAVING hour + INTERVAL {60 + MINUTES_LATE} MINUTE <= bank_clock()::TIMESTAMP
        """,
        {"first": reference[0]},
    ).df()
    known = stored.payments.reindex(counted.hour).to_numpy() if len(stored) else np.nan
    waiting = counted.loc[counted.payments.to_numpy() != known, ["hour"]]
    if waiting.empty and not unsure:
        return nothing
    new = _measured(payments, waiting) if len(waiting) else waiting
    same = stored[~stored.index.isin(new.hour)].reset_index()
    hours = pd.concat([same.assign(is_new=False), new.assign(is_new=True)])
    hours = hours.sort_values("hour", ignore_index=True)
    return hours.assign(is_reference=hours.hour < last + pd.Timedelta(days=1))


def _measured(payments: duckdb.DuckDBPyConnection, waiting: pd.DataFrame) -> pd.DataFrame:
    """The signals of some hours."""
    days = (waiting.hour - pd.Timedelta(hours=DAY_STARTS_AT)).dt.date
    return payments.execute(
        f"""
        WITH paid AS (
            SELECT *, date_trunc('hour', event_time)::TIMESTAMP AS hour,
                greatest({SMALLEST}, least(1 - {SMALLEST}, {SCORE})) AS chance
            FROM scored($first, $last)
        )
        SELECT hour,
            count(*)::DOUBLE AS payments,
            count(*) FILTER (channel = 'online') / count(*) AS online,
            count(*) FILTER (channel = 'online' AND device_days IS NULL)
                / nullif(count(*) FILTER (channel = 'online'), 0) AS without_device,
            exp(avg(ln(1 + amount))) - 1 AS amount,
            avg(ln(chance / (1 - chance))) AS score,
            count(*) FILTER (is_alert)::DOUBLE AS alerts
        FROM paid
        WHERE hour IN (FROM waiting)
        GROUP BY hour
        """,
        {"first": days.min(), "last": days.max()},
    ).df()


@test
def comes_in_order(hours: pd.DataFrame, *args) -> None:
    assert hours.hour.is_monotonic_increasing, "An earlier hour comes after a later one"


@test
def has_finite_signals(hours: pd.DataFrame, *args) -> None:
    endless = np.isinf(hours.select_dtypes("number")).any(axis=1).sum()
    assert endless == 0, f"{endless} hours have an infinite signal"


@test
def has_no_hour_twice(hours: pd.DataFrame, *args) -> None:
    twice = int(hours.hour.duplicated().sum())
    assert twice == 0, f"{twice} hours are there twice"
