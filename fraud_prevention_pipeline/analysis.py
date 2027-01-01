"""What the blocks of the case analysis share: its tables, and the days it may count.

The service prepares what the Case desk shows beside a score. How something is computed stands
in its block. Without this service the desk still has the queue, the score and its reasons,
because these come with the alert.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
import psycopg

from fraud_prevention_pipeline.scorecard import current

CLOSED_AFTER = 7  # days after the payment, as in the view `review_queue`

TABLES = """
CREATE SCHEMA IF NOT EXISTS analysis;
-- What payments usually look like, learned anew from each day of the bank.
CREATE TABLE IF NOT EXISTS analysis.forests (
    last_day   date PRIMARY KEY,
    first_day  date NOT NULL,
    payments   integer NOT NULL,
    file       bytea NOT NULL,
    learned_at timestamptz NOT NULL DEFAULT now()
);
-- What the other models and the closed cases say about a payment with an alert.
CREATE TABLE IF NOT EXISTS analysis.cases (
    payment_id     text PRIMARY KEY,
    event_time     timestamptz NOT NULL,
    model_version  text NOT NULL,
    unusual        jsonb,
    second_opinion jsonb NOT NULL,
    versions       real[] NOT NULL,
    similar_cases  jsonb,
    pattern        smallint,
    compared_until date,
    explained_at   timestamptz NOT NULL DEFAULT now()
);
-- What a page shows about many payments. Each run replaces its rows.
CREATE TABLE IF NOT EXISTS analysis.facts (
    name      text PRIMARY KEY,
    first_day date NOT NULL,
    last_day  date NOT NULL,
    content   jsonb NOT NULL,
    made_at   timestamptz NOT NULL DEFAULT now()
);
"""


def fact(connection: psycopg.Connection, name: str) -> dict[str, Any] | None:
    """The content of a row of `analysis.facts`, if a run has written it."""
    row = connection.execute(
        "SELECT content FROM analysis.facts WHERE name = %s", [name]
    ).fetchone()
    return row[0] if row else None


def first_day_to_count() -> pd.Timestamp:
    """The first day on which the scorecard was tested.

    It has seen the days before it, so it is right about them more often than about new ones.
    """
    return pd.Timestamp(current().tested_on["first_day"])
