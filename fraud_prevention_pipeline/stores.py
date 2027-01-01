"""The lake and the database, as the monitoring and the analysis of cases read them."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from pathlib import Path
from tempfile import gettempdir
from typing import Any

import duckdb
import numpy as np
import pandas as pd
import psycopg

from fraud_prevention_pipeline.features import FEATURES

# A day of the bank goes from 04:00 to 04:00 UTC, because the fewest cards pay at that hour.
# It is over when a payment this many hours into the next one has arrived.
DAY_STARTS_AT = 4
HOURS_LATE = 1

TEXTS = ("channel", "category")
NUMBERS = tuple(name for name in FEATURES if name not in TEXTS)
SCORE = "fraud_probability"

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
    "shop_days": (0.001, 1, 3, 7, 14),
    "device_days": (0.001, 1, 3, 7, 14),
    "country_days": (0.001, 1, 3, 7, 14),
    "category_share": (0.05, 0.1, 0.2, 0.3, 0.5),
    "hour_share": (0.05, 0.1, 0.15, 0.2, 0.3),
    "history_days": (1, 3, 7, 14),
    SCORE: (0.0001, 0.0003, 0.001, 0.003, 0.01, 0.03, 0.1, 0.3),
}
MISSING = ("minutes_since_last", "travel_kmh", "device_days")


def lake() -> duckdb.DuckDBPyConnection:
    """DuckDB with the scored payments, each with the `day` of the bank it belongs to.

    `payments(first, last)` has the payments of some days, `full_days()` counts those of the
    days that are over. The table loses its oldest date at some point, and with it the first
    hours of a day of the bank. That day no longer counts as a full one.
    """
    table = f"delta_scan('{os.environ['LAKE_ROOT']}/scored_payments')"
    # What does not fit into the limit goes to disk. The default folder is the one in which the
    # process runs, and a container may not write there.
    overflow = str(Path(gettempdir(), "duckdb"))
    connection = duckdb.connect(
        config={"threads": 2, "memory_limit": "400MB", "temp_directory": overflow}
    )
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


def query(connection: psycopg.Connection, sql: str, values: Mapping[str, Any]) -> pd.DataFrame:
    """The rows of a query. Its columns are there even if it has no rows."""
    cursor = connection.execute(sql, values)
    names = [column.name for column in cursor.description or ()]
    return pd.DataFrame(cursor.fetchall(), columns=names)


def places(values: pd.Series, name: str, names: list[str] | None = None) -> tuple[np.ndarray, int]:
    """The bar of each value in a chart of `BINS`, and the number of bars.

    A text has a bar for each name of the reference and a last one for unknown names.
    """
    if names is not None:
        codes = pd.Index(names).get_indexer(values)
        return np.where(codes < 0, len(names), codes), len(names) + 1
    edges = BINS[name]
    place = np.searchsorted(edges, values.to_numpy(), side="right")
    if name not in MISSING:
        return place, len(edges) + 1
    return np.where(values.isna(), 0, place + 1), len(edges) + 2


def as_json(value: Any) -> str:
    """JSON without NaN, which PostgreSQL refuses."""
    return json.dumps(value, allow_nan=False, default=str)
