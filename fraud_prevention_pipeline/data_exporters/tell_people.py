"""Tells people about a new problem, once."""

import json
import os
import urllib.request
from datetime import UTC, datetime
from math import exp

import pandas as pd

from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import DAY_STARTS_AT, database

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

# What the signals of the hourly watch are called, and how their values are written.
SIGNALS = {
    "payments": ("Payments per hour", "{:,.0f}".format),
    "online": ("Share of online payments", "{:.0%}".format),
    "without_device": ("Online payments without a device", "{:.0%}".format),
    "amount": ("Typical amount", "€{:.2f}".format),
    "score": ("Typical probability of fraud", lambda log_odds: f"{1 / (1 + exp(-log_odds)):.4%}"),
    "alerts": ("Alerts per hour", "{:.1f}".format),
}
ONE_EVENT = pd.Timedelta(hours=6)  # Changes that start this close together have one cause.
SECONDS = 10


@data_exporter
def tell_people(*args, **kwargs) -> None:
    """Writes a notice for each new alarm and each sure change that the hourly watch found.

    A problem that goes on for weeks has one notice: its cause and its first day are the key
    of the table. A finding to `watch` stays on the pages, because nobody has to act on it.
    With ALERT_WEBHOOK_URL set, each notice also goes there as {"text": ...}, which Slack,
    Mattermost and Teams workflows accept. One that fails is sent again by the next run.
    """
    with database() as connection:
        for notice in [*_alarms(connection), *_shifts(connection)]:
            connection.execute(
                "INSERT INTO monitoring.notices (cause, since, title, text)"
                " VALUES (%s, %s, %s, %s) ON CONFLICT (cause, since) DO NOTHING",
                notice,
            )
        connection.commit()
        webhook = os.environ.get("ALERT_WEBHOOK_URL")
        waiting = connection.execute(
            "SELECT cause, since, title, text FROM monitoring.notices"
            " WHERE delivered_at IS NULL ORDER BY since"
        ).fetchall()
        for cause, since, title, text in waiting if webhook else ():
            _post(webhook, f"*{title}*\n{text}")
            connection.execute(
                "UPDATE monitoring.notices SET delivered_at = %s WHERE cause = %s AND since = %s",
                [datetime.now(UTC), cause, since],
            )
            connection.commit()


def _alarms(connection) -> list[tuple]:
    """The alarms of all verdicts. The wording is that of the first day of a problem."""
    rows = connection.execute(
        """
        SELECT DISTINCT ON (one->>'cause', one->>'since') one->>'cause', one->>'since',
            one->>'title', concat_ws(' ', one->>'text', one->>'advice')
        FROM monitoring.days, jsonb_array_elements(findings) AS one
        WHERE model_version = %s AND one->>'severity' = 'alarm'
        ORDER BY one->>'cause', one->>'since', day
        """,
        [current().version],
    ).fetchall()
    start = pd.Timedelta(hours=DAY_STARTS_AT)
    return [
        (cause, pd.Timestamp(since, tz="UTC") + start, title, text)
        for cause, since, title, text in rows
    ]


def _shifts(connection) -> list[tuple]:
    """One notice per event. A fault moves several signals, and some of them take longer."""
    rows = connection.execute(
        "SELECT signal, found_at, started_at, value, usual, size, is_back"
        " FROM monitoring.shifts WHERE model_version = %s AND is_sure"
        " ORDER BY found_at, abs(size) DESC",
        [current().version],
    ).fetchall()
    notices, since, told_at = [], None, None
    for signal, found_at, started_at, value, usual, _, is_back in rows:
        name, write = SIGNALS[signal]
        said = (
            f"{name} back at {write(value)}"
            if is_back
            else f"{name}: {write(value)} in place of {write(usual)}"
        )
        if since is None or abs(started_at - since) > ONE_EVENT:
            since, told_at = started_at, found_at
            text = f"The change began around {since:%d %B, %H:%M} UTC."
            notices.append(["shift", since, said, text])
        elif found_at == told_at:
            notices[-1][3] += f" {said}."
    end = "The verdict on the day follows when it is over."
    return [(cause, since, title, f"{text} {end}") for cause, since, title, text in notices]


def _post(url: str, text: str) -> None:
    """Raises if the other side refuses, so the run fails and the next one tries again."""
    request = urllib.request.Request(
        url, json.dumps({"text": text}).encode(), {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=SECONDS):
        pass
