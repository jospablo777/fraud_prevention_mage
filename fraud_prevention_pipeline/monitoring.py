"""What the blocks of the monitoring service share: the data, the calendar and the tables.

How something is measured, and what counts as too much, stands in its block.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
import psycopg

from fraud_prevention_pipeline.features import FEATURES

# A day of the bank goes from 04:00 to 04:00 UTC, because the fewest cards pay at that hour.
# The verdict of a day waits for a payment this many hours into the next one, and for the
# reports of fraud up to its end.
DAY_STARTS_AT = 4
HOURS_LATE = 1
HOURS_WITHOUT_REPORTS = 6

TEXTS = ("channel", "category")
NUMBERS = tuple(name for name in FEATURES if name not in TEXTS)
SCORE = "fraud_probability"
EXTREME = 0.999  # Fewer than one in a thousand amounts of the reference is above this quantile.

# Edges between the bars that the pages draw. The first bar of a feature that can be missing
# is for the missing values.
BINS: dict[str, tuple[float, ...]] = {
    "amount": (1, 2, 5, 10, 20, 50, 100, 200, 500, 1000),
    "times_usual_amount": (0.1, 0.25, 0.5, 0.75, 1, 1.5, 2, 4, 8, 16),
    "spent_24h": (5, 10, 20, 50, 100, 200, 500, 1000, 2000),
    "payments_1h": (2, 3, 4, 5, 6),
    "payments_24h": (2, 3, 4, 5, 6, 8, 11),
    "small_payments_1h": (1, 2, 3, 4),
    "same_amount_1h": (2, 3, 4, 5),
    "minutes_since_last": (1, 5, 15, 60, 360, 1440, 4320, 10080),
    "travel_kmh": (1, 10, 50, 100, 300, 900),
    "shop_days": (0.001, 1, 3, 7, 14, 21, 30),
    "device_days": (0.001, 1, 3, 7, 14, 21, 30),
    "country_days": (0.001, 1, 3, 7, 14, 21, 30),
    "category_share": (0.05, 0.1, 0.2, 0.3, 0.5),
    "hour_share": (0.05, 0.1, 0.15, 0.2, 0.3),
    "history_days": (1, 3, 7, 14, 21, 30),
    SCORE: (0.0001, 0.0003, 0.001, 0.003, 0.01, 0.03, 0.1, 0.3),
}
MISSING = ("minutes_since_last", "travel_kmh", "device_days")

MEASURE = ("day", "monitor", "subject", "value", "usual", "low", "high", "detail")

TABLES = """
CREATE SCHEMA IF NOT EXISTS monitoring;
-- The days on which a scorecard was tested. Every later day is compared with them.
CREATE TABLE IF NOT EXISTS monitoring.reference (
    model_version text PRIMARY KEY,
    first_day     date NOT NULL,
    last_day      date NOT NULL,
    facts         jsonb NOT NULL,
    set_at        timestamptz NOT NULL DEFAULT now()
);
-- One verdict per day. A day with other counts than these gets a new one.
CREATE TABLE IF NOT EXISTS monitoring.days (
    model_version text NOT NULL,
    day           date NOT NULL,
    payments      integer NOT NULL,
    reports       integer NOT NULL,
    findings      jsonb NOT NULL,
    states        jsonb NOT NULL,
    judged_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (model_version, day)
);
-- What was measured on a day, next to its usual value and the limits.
CREATE TABLE IF NOT EXISTS monitoring.measures (
    model_version text NOT NULL,
    day           date NOT NULL,
    monitor       text NOT NULL,
    subject       text NOT NULL,
    value         double precision,
    usual         double precision,
    low           double precision,
    high          double precision,
    detail        jsonb,
    PRIMARY KEY (model_version, day, monitor, subject)
);
CREATE TABLE IF NOT EXISTS monitoring.hours (
    hour   timestamptz NOT NULL,
    signal text NOT NULL,
    value  double precision NOT NULL,
    PRIMARY KEY (hour, signal)
);
-- The hours at which a signal went to another level.
CREATE TABLE IF NOT EXISTS monitoring.shifts (
    signal     text NOT NULL,
    found_at   timestamptz NOT NULL,
    started_at timestamptz NOT NULL,
    value      double precision NOT NULL,
    usual      double precision NOT NULL,
    size       double precision NOT NULL,
    is_back    boolean NOT NULL,
    PRIMARY KEY (signal, found_at)
);
-- What people were told, once per cause and start.
CREATE TABLE IF NOT EXISTS monitoring.notices (
    cause        text NOT NULL,
    since        timestamptz NOT NULL,
    title        text NOT NULL,
    text         text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    PRIMARY KEY (cause, since)
);
-- Reports of Evidently as compressed HTML.
CREATE TABLE IF NOT EXISTS monitoring.reports (
    day     date PRIMARY KEY,
    html    bytea NOT NULL,
    made_at timestamptz NOT NULL DEFAULT now()
);
"""


def folder() -> Path:
    """Where the service keeps the payments of the reference and the fitted monitors."""
    return Path(os.environ["MONITORING_ROOT"])


def lake() -> duckdb.DuckDBPyConnection:
    """DuckDB with the scored payments, each with the `day` of the bank it belongs to.

    `payments(first, last)` has the payments of some days, `full_days()` counts those of the
    days that are over. The table loses its oldest date at some point, and with it the first
    hours of a day of the bank. That day no longer counts as a full one.
    """
    table = f"delta_scan('{os.environ['LAKE_ROOT']}/scored_payments')"
    connection = duckdb.connect(config={"threads": 2, "memory_limit": "400MB"})
    connection.execute("SET TimeZone = 'UTC'")
    connection.execute("LOAD delta")
    connection.execute(f"""
        CREATE MACRO bank_day(time) AS (time - INTERVAL {DAY_STARTS_AT} HOUR)::DATE;
        CREATE MACRO payments(first, last) AS TABLE
            SELECT *, bank_day(event_time) AS day
            FROM {table}
            WHERE event_date::DATE BETWEEN first::DATE AND last::DATE + 1
              AND bank_day(event_time) BETWEEN first::DATE AND last::DATE;
        CREATE MACRO full_days() AS TABLE
            SELECT bank_day(event_time) AS day, count(*)::INTEGER AS payments
            FROM {table}
            GROUP BY ALL
            HAVING day >= (SELECT min(event_date)::DATE FROM {table})
               AND day + INTERVAL {24 + DAY_STARTS_AT + HOURS_LATE} HOUR
                   <= (SELECT max(event_time)::TIMESTAMP FROM {table});
    """)
    return connection


def lake_is_ready() -> bool:
    """False until the scoring service has created the table."""
    return any(Path(os.environ["LAKE_ROOT"], "scored_payments", "_delta_log").glob("*.json"))


def database() -> psycopg.Connection:
    """PostgreSQL, with the reports of fraud and the results of the monitoring."""
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        options="-c timezone=UTC",
    )


def known_until(
    payments: duckdb.DuckDBPyConnection, connection: psycopg.Connection
) -> pd.Timestamp:
    """The time up to which the bank has heard of fraud. A day is judged when it has passed.

    A long silence counts as well: a monitor that waits for the next report would never
    notice that no report comes any more.
    """
    [reported] = connection.execute("SELECT max(reported_at) FROM fraud_reports").fetchone()
    [paid] = payments.execute(
        f"SELECT max(event_time) - INTERVAL {HOURS_WITHOUT_REPORTS} HOUR"
        f" FROM delta_scan('{os.environ['LAKE_ROOT']}/scored_payments')"
    ).fetchone()
    return max(pd.Timestamp(time) for time in (reported, paid) if time is not None)


def query(connection: psycopg.Connection, sql: str, values: Mapping[str, Any]) -> pd.DataFrame:
    """The rows of a query. Its columns are there even if it has no rows."""
    cursor = connection.execute(sql, values)
    names = [column.name for column in cursor.description or ()]
    return pd.DataFrame(cursor.fetchall(), columns=names)


def measured(rows: Iterable[Mapping[str, Any]]) -> pd.DataFrame:
    """Measurements in the columns of the table `monitoring.measures`."""
    table = pd.DataFrame(list(rows), columns=list(MEASURE))
    numbers = ["value", "usual", "low", "high"]
    return table.astype(dict.fromkeys(numbers, "float64"))


def per_theft(points: np.ndarray, payments: pd.DataFrame) -> np.ndarray:
    """The mean points of each card and day.

    The payments of one theft resemble each other. Ten of them say as much as one.
    """
    _, theft = np.unique(
        payments.day.astype(str) + payments.card_id.astype(str), return_inverse=True
    )
    size = np.bincount(theft)
    return np.column_stack([np.bincount(theft, column) / size for column in points.T])


def places(values: pd.Series, name: str, names: list[str] | None = None) -> tuple[np.ndarray, int]:
    """The bar of each value in a chart of `BINS`, and the number of bars.

    A text has a bar for each name of the reference and a last one for unknown names.
    """
    if names is not None:
        codes = pd.Categorical(values, categories=names).codes
        return np.where(codes < 0, len(names), codes), len(names) + 1
    edges = BINS[name]
    place = np.searchsorted(edges, values.to_numpy(), side="right")
    if name not in MISSING:
        return place, len(edges) + 1
    return np.where(values.isna(), 0, place + 1), len(edges) + 2


def as_json(value: Any) -> str:
    """JSON without NaN, which PostgreSQL refuses."""
    return json.dumps(value, allow_nan=False, default=str)
