"""Alerts, reports of fraud, the analysts' decisions and the monitor's verdict, in PostgreSQL."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import psycopg
import pyarrow as pa
from psycopg.rows import dict_row

from risk_viewer.settings import settings

LONGEST_QUEUE = 200


def _rows(sql: str, **parameters: object) -> list[dict[str, Any]]:
    options = settings()
    with psycopg.connect(
        host=options.postgres_host,
        port=options.postgres_port,
        dbname=options.postgres_db,
        user=options.postgres_user,
        password=options.postgres_password,
        connect_timeout=5,
        options="-c TimeZone=UTC -c statement_timeout=10000",
        row_factory=dict_row,
    ) as connection:
        cursor = connection.execute(sql, parameters)
        return cursor.fetchall() if cursor.description else []


def queue(
    *, only_open: bool = True, detector: str = "", limit: int = LONGEST_QUEUE
) -> list[dict[str, Any]]:
    """Flagged payments, the largest expected loss first. `detector` keeps the ones it found."""
    return _rows(
        """
        SELECT * FROM review_queue
        WHERE (is_open OR NOT %(only_open)s) AND strpos(detectors, %(detector)s) > 0
        ORDER BY expected_loss DESC, event_time DESC
        LIMIT %(limit)s
        """,
        only_open=only_open,
        detector=detector,
        limit=limit,
    )


def open_cases() -> dict[str, Any]:
    """How many payments wait for a decision, and how much fraud is expected in them."""
    [row] = _rows(
        """
        SELECT count(*) AS cases, coalesce(sum(fraud_probability * amount), 0) AS expected
        FROM review_queue WHERE is_open
        """
    )
    return row


def alerts_per_hour(since: datetime) -> list[dict[str, Any]]:
    return _rows(
        """
        SELECT to_char(date_trunc('hour', event_time), 'YYYY-MM-DD"T"HH24:MI:SS') AS time,
               detector, count(*) AS alerts
        FROM alerts WHERE event_time > %(since)s
        GROUP BY 1, 2 ORDER BY 1, 2
        """,
        since=since,
    )


def reports() -> pa.Table:
    """The payments that cardholders reported as fraud."""
    rows = _rows("SELECT payment_id FROM fraud_reports")
    return pa.Table.from_pylist(rows, pa.schema({"payment_id": pa.string()}))


def verdict() -> dict[str, Any] | None:
    """What the monitoring found on the last day it judged. None before its first verdict."""
    [table] = _rows("SELECT to_regclass('monitoring.days') IS NOT NULL AS exists")
    rows = table["exists"] and _rows(
        """
        SELECT day, findings FROM monitoring.days
        JOIN monitoring.reference USING (model_version)
        ORDER BY set_at DESC, day DESC LIMIT 1
        """
    )
    return rows[0] if rows else None


def decide(payment_id: str, decision: str, analyst: str, note: str) -> None:
    _rows(
        """
        INSERT INTO reviews (payment_id, decision, analyst, note)
        VALUES (%(payment_id)s, %(decision)s, %(analyst)s, %(note)s)
        """,
        payment_id=payment_id,
        decision=decision,
        analyst=analyst,
        note=note,
    )
