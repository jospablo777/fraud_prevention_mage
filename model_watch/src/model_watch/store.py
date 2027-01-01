"""Reads the schema `monitoring`, whose tables the pipelines of the monitoring service write.

The pages of the simulated bank also read which of its thefts had an alert or a report.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from math import exp, isfinite
from typing import Any

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from model_watch.settings import Settings

MOST_DAYS = 120
DAY_STARTS_AT = 4  # a day of the bank goes from 04:00 to 04:00 UTC
USUAL_WIDTH = 2  # standard deviations of the same hour on the reference days

NUMBERS = ("value", "usual", "low", "high")


class Store:
    def __init__(self, settings: Settings) -> None:
        self.pool = ConnectionPool(
            kwargs={
                "host": settings.postgres_host,
                "port": settings.postgres_port,
                "dbname": settings.postgres_db,
                "user": settings.postgres_user,
                "password": settings.postgres_password,
                # The pages never write.
                "options": "-c timezone=UTC -c default_transaction_read_only=on",
                "row_factory": dict_row,
            },
            min_size=1,
            max_size=4,
            timeout=5,
            check=ConnectionPool.check_connection,
            open=False,
        )

    def monitor(self) -> dict[str, Any]:
        """Everything about the days except the details, as one list per measurement.

        `days` gives the order. A usual value or a limit that never changes is a single number.
        """
        with self.pool.connection() as connection:
            reference = _reference(connection)
            if reference is None:
                return {"ready": False}
            model = {"model": reference["model_version"]}
            days = connection.execute(
                "SELECT * FROM (SELECT day, payments, reports, findings, states, judged_at"
                " FROM monitoring.days WHERE model_version = %(model)s"
                " ORDER BY day DESC LIMIT %(most)s) AS latest ORDER BY day",
                model | {"most": MOST_DAYS},
            ).fetchall()
            place = {row["day"]: number for number, row in enumerate(days)}
            measures = connection.execute(
                "SELECT day, monitor, subject, value, usual, low, high FROM monitoring.measures"
                " WHERE model_version = %(model)s AND monitor <> 'shares' AND day >= %(first)s"
                " ORDER BY monitor, subject",
                model | {"first": min(place, default=date.max)},
            ).fetchall()
            notices = connection.execute(
                "SELECT cause, since, title, text, created_at, delivered_at"
                " FROM monitoring.notices ORDER BY since DESC, cause LIMIT 50"
            ).fetchall()
        return {
            "ready": True,
            "model": reference["model_version"],
            "reference": {name: reference[name] for name in ("first_day", "last_day", "set_at")},
            "facts": reference["facts"],
            "days": list(place),
            "payments": [row["payments"] for row in days],
            "reports": [row["reports"] for row in days],
            "findings": [row["findings"] for row in days],
            "states": [row["states"] for row in days],
            "judged_at": max((row["judged_at"] for row in days), default=None),
            "measures": _columns(measures, place),
            "notices": notices,
        }

    def details(self, day: date) -> dict[str, dict[str, Any]]:
        """What a day has besides its numbers: bars of the charts, broken shops, examples."""
        with self.pool.connection() as connection:
            reference = _reference(connection)
            if reference is None:
                return {}
            rows = connection.execute(
                "SELECT monitor, subject, detail FROM monitoring.measures"
                " WHERE model_version = %s AND day = %s AND detail IS NOT NULL",
                [reference["model_version"], day],
            ).fetchall()
        found: dict[str, dict[str, Any]] = {}
        for row in rows:
            found.setdefault(row["monitor"], {})[row["subject"]] = row["detail"]
        return found

    def hours(self, days: int) -> dict[str, Any]:
        """The signals of the last days next to the same hours of the reference."""
        with self.pool.connection() as connection:
            reference = _reference(connection)
            if reference is None:
                return {"hours": [], "signals": {}, "shifts": []}
            start = timedelta(hours=DAY_STARTS_AT)
            window = {
                "first": datetime.combine(reference["first_day"], datetime.min.time()) + start,
                "last": datetime.combine(reference["last_day"], datetime.min.time())
                + timedelta(days=1)
                + start,
                "days": days,
            }
            rows = connection.execute(
                """
                WITH usual AS (
                    SELECT signal, extract(hour FROM hour) AS clock, avg(value) AS mean,
                        coalesce(stddev_samp(value), 0) AS deviation
                    FROM monitoring.hours
                    WHERE hour >= %(first)s AND hour < %(last)s
                    GROUP BY signal, clock
                )
                SELECT hour, signal, value, mean, deviation
                FROM monitoring.hours
                JOIN usual USING (signal)
                WHERE clock = extract(hour FROM hour)
                  AND hour > (SELECT max(hour) FROM monitoring.hours)
                      - make_interval(days => %(days)s)
                ORDER BY hour, signal
                """,
                window,
            ).fetchall()
            shifts = connection.execute(
                "SELECT signal, found_at, started_at, value, usual, size, is_back"
                " FROM monitoring.shifts ORDER BY found_at"
            ).fetchall()
        hours = sorted({row["hour"] for row in rows})
        place = {hour: number for number, hour in enumerate(hours)}
        signals: dict[str, dict[str, list[float | None]]] = {}
        for row in rows:
            columns = signals.setdefault(
                row["signal"], {name: [None] * len(hours) for name in NUMBERS}
            )
            width = USUAL_WIDTH * row["deviation"]
            values = (row["value"], row["mean"], row["mean"] - width, row["mean"] + width)
            for name, value in zip(NUMBERS, values, strict=True):
                columns[name][place[row["hour"]]] = _readable(row["signal"], value)
        for shift in shifts:
            for name in ("value", "usual"):
                shift[name] = _readable(shift["signal"], shift[name])
        return {"hours": hours, "signals": signals, "shifts": shifts}

    def judged(self, most: int) -> list[date]:
        """The last days that have a verdict, in order."""
        with self.pool.connection() as connection:
            reference = _reference(connection)
            if reference is None:
                return []
            rows = connection.execute(
                "SELECT day FROM monitoring.days WHERE model_version = %s"
                " ORDER BY day DESC LIMIT %s",
                [reference["model_version"], most],
            ).fetchall()
        return sorted(row["day"] for row in rows)

    def outcomes(self, payments: list[str]) -> tuple[dict[str, set[str]], set[str]]:
        """The detectors that raised an alert for each of these payments, and the reported ones."""
        with self.pool.connection() as connection:
            alerts = connection.execute(
                "SELECT payment_id, array_agg(detector) AS detectors FROM alerts"
                " WHERE payment_id = ANY(%s) GROUP BY payment_id",
                [payments],
            ).fetchall()
            reports = connection.execute(
                "SELECT payment_id FROM fraud_reports WHERE payment_id = ANY(%s)", [payments]
            ).fetchall()
        return (
            {row["payment_id"]: set(row["detectors"]) for row in alerts},
            {row["payment_id"] for row in reports},
        )

    def report(self, day: date) -> bytes | None:
        """The report of Evidently on a day, as compressed HTML."""
        with self.pool.connection() as connection:
            if not _exists(connection):
                return None
            row = connection.execute(
                "SELECT html FROM monitoring.reports WHERE day = %s", [day]
            ).fetchone()
        return row and bytes(row["html"])


def _exists(connection) -> bool:
    """False until the first run of the monitoring service has created its tables."""
    row = connection.execute("SELECT to_regclass('monitoring.reports') AS found").fetchone()
    return row["found"] is not None


def _reference(connection) -> dict[str, Any] | None:
    """The scorecard that is watched now, with the days on which it was tested."""
    if not _exists(connection):
        return None
    return connection.execute(
        "SELECT model_version, first_day, last_day, facts, set_at FROM monitoring.reference"
        " ORDER BY set_at DESC LIMIT 1"
    ).fetchone()


def _columns(rows: list[dict[str, Any]], place: dict[date, int]) -> dict[str, Any]:
    measures: dict[str, dict[str, dict[str, Any]]] = {}
    for row in rows:
        if row["day"] not in place:
            continue
        subject = measures.setdefault(row["monitor"], {}).setdefault(
            row["subject"], {name: [None] * len(place) for name in NUMBERS}
        )
        for name in NUMBERS:
            subject[name][place[row["day"]]] = _rounded(row[name])
    for subjects in measures.values():
        for columns in subjects.values():
            for name in NUMBERS[1:]:
                if len(set(columns[name])) == 1:
                    columns[name] = columns[name][0]
    return measures


def _readable(signal: str, value: float) -> float | None:
    """The score comes as a mean of log-odds. People read a probability."""
    return _rounded(1 / (1 + exp(-value)) if signal == "score" else value)


def _rounded(value: float | None) -> float | None:
    """Five digits are more than a chart can show, and make the answer half as long."""
    return float(f"{value:.5g}") if value is not None and isfinite(value) else None
