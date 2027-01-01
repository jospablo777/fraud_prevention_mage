"""What the blocks of the monitoring service share: its tables and a few calculations.

How something is measured, and what counts as too much, stands in its block.
"""

from __future__ import annotations

import os
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
import psycopg

# The verdict of a day waits for the reports of fraud up to its end, or for this many hours
# without any.
HOURS_WITHOUT_REPORTS = 6
EXTREME = 0.999  # Fewer than one in a thousand amounts of the reference is above this quantile.

# What `set_reference` leaves on the volume for each scorecard.
FILES = (
    "inputs.pkl",
    "performance.pkl",
    "sample.parquet",
    "shops.parquet",
    "usual_reports.parquet",
)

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
    model_version text NOT NULL,
    hour          timestamptz NOT NULL,
    signal        text NOT NULL,
    value         double precision NOT NULL,
    PRIMARY KEY (model_version, hour, signal)
);
-- The hours at which a signal went to another level. Two runs in a row have found a sure one.
CREATE TABLE IF NOT EXISTS monitoring.shifts (
    model_version text NOT NULL,
    signal        text NOT NULL,
    found_at      timestamptz NOT NULL,
    started_at    timestamptz NOT NULL,
    value         double precision NOT NULL,
    usual         double precision NOT NULL,
    size          double precision NOT NULL,
    is_back       boolean NOT NULL,
    is_sure       boolean NOT NULL,
    PRIMARY KEY (model_version, signal, found_at)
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


def has_files(version: str) -> bool:
    """False if the volume has lost a file of this scorecard's reference."""
    return all((folder() / version / name).exists() for name in FILES)


def known_until(
    payments: duckdb.DuckDBPyConnection, connection: psycopg.Connection
) -> pd.Timestamp:
    """The time up to which the bank has heard of fraud. A day is judged when it has passed.

    A long silence counts as well: a monitor that waits for the next report would never
    notice that no report comes any more.
    """
    [now] = payments.execute("SELECT bank_clock()").fetchone()
    [reported] = connection.execute(
        "SELECT max(reported_at) FROM fraud_reports WHERE reported_at <= %s", [now]
    ).fetchone()
    silent = now - pd.Timedelta(hours=HOURS_WITHOUT_REPORTS)
    return pd.Timestamp(silent if reported is None else max(silent, reported))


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
