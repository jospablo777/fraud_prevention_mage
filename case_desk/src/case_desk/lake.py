"""Live questions to the scored payments, which the streams keep in a Delta table.

Each query sees the newest version of the table. On the 1.4 million payments of 30 days, the
slowest one here takes 50 ms with two threads, so nothing has to be prepared for it.

Source: DuckDB, Delta extension, https://duckdb.org/docs/2.0/core_extensions/delta.html
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path
from threading import Lock
from typing import Any

import duckdb

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.rules import Rule, sentence, sql, written

BASICS = (
    "payment_id, event_time, card_id, amount, merchant_id, category, channel, device_id, city,"
    " country, fraud_probability AS probability, is_alert"
)
SEARCHED = ("payment_id", "card_id", "merchant_id", "device_id")
MOST_FOUND = 50
MOST_OF_A_CARD = 1000
MOST_CONNECTED = 40
AROUND = timedelta(hours=24)
# The chart with the scores of the week. A probability of 0.0006% has log-odds of -12.
SCORE_BARS, LOG_ODDS = 54, (-12.0, 6.0)


class NoPayments(LookupError):
    """The streams have not scored a payment yet."""


class Lake:
    """Read-only. Each query sees the newest version of the table."""

    def __init__(self, root: Path) -> None:
        self._table = root / "scored_payments"
        self._ready = False
        self._lock = Lock()
        self._database = duckdb.connect(config={"threads": 2, "memory_limit": "300MB"})
        self._database.execute("SET GLOBAL TimeZone = 'UTC'")
        self._database.execute("LOAD delta")

    def _prepare(self) -> None:
        """Gives the table a name, which DuckDB only accepts once the table exists.

        Requests run in several threads, and one connection serves one of them at a time.
        """
        with self._lock:
            if self._ready:
                return
            if not any((self._table / "_delta_log").glob("*.json")):
                raise NoPayments
            path = str(self._table).replace("'", "''")
            self._database.execute(
                f"CREATE MACRO payments() AS TABLE SELECT * FROM delta_scan('{path}')"
            )
            self._ready = True

    def _rows(self, query: str, values: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if not self._ready:
            self._prepare()
        with self._database.cursor() as cursor:
            found = cursor.execute(query, values)
            names = [column[0] for column in found.description]
            return [dict(zip(names, row, strict=True)) for row in found.fetchall()]

    def payment(self, payment_id: str) -> dict[str, Any] | None:
        """A payment with its 17 details and its score."""
        rows = self._rows(
            f"SELECT {BASICS}, expected_loss, model_version,"
            f" {{{', '.join(f"'{name}': {name}" for name in FEATURES)}}} AS values"
            " FROM payments() WHERE payment_id = $payment_id",
            {"payment_id": payment_id},
        )
        return rows[0] if rows else None

    def first_date(self) -> date:
        """The oldest one that the table has."""
        [row] = self._rows("SELECT min(event_date)::DATE AS first FROM payments()")
        return row["first"]

    def payments(self, payment_ids: list[str]) -> list[dict[str, Any]]:
        """Those of the payments that the table still has."""
        return self._rows(
            f"SELECT {BASICS}, expected_loss FROM payments()"
            " WHERE list_contains($payment_ids, payment_id)",
            {"payment_ids": payment_ids},
        )

    def found(self, column: str, value: str) -> list[dict[str, Any]]:
        """The newest payments of a card, a shop or a device."""
        if column not in SEARCHED:
            raise ValueError(f"No search by {column}")
        return self._rows(
            f"SELECT {BASICS} FROM payments() WHERE {column} = $value"
            f" ORDER BY event_time DESC LIMIT {MOST_FOUND}",
            {"value": value},
        )

    def of_card(self, card_id: str) -> list[dict[str, Any]]:
        """All payments of a card that the table still has, in order."""
        rows = self._rows(
            f"SELECT {BASICS} FROM payments() WHERE card_id = $card_id"
            f" ORDER BY event_time DESC LIMIT {MOST_OF_A_CARD}",
            {"card_id": card_id},
        )
        return rows[::-1]

    def of_device(self, device_id: str, card_id: str) -> dict[str, Any]:
        """What the same device paid with other cards: how many payments, and the newest ones."""
        where = "FROM payments() WHERE device_id = $device_id AND card_id <> $card_id"
        wanted = {"device_id": device_id, "card_id": card_id}
        [total] = self._rows(f"SELECT count(*) AS payments {where}", wanted)
        return total | {"newest": self._newest(where, wanted)}

    def of_shop(self, merchant_id: str, time: datetime, card_id: str) -> dict[str, Any]:
        """Other cards at a shop within a day of a payment: how many payments, how many of them
        with an alert, and the newest of these.
        """
        window = {
            "shop": merchant_id,
            "first": time - AROUND,
            "last": time + AROUND,
            "card_id": card_id,
        }
        where = (
            "FROM payments() WHERE merchant_id = $shop AND event_time BETWEEN $first AND $last"
            " AND event_date BETWEEN strftime($first, '%Y-%m-%d') AND strftime($last, '%Y-%m-%d')"
            " AND card_id <> $card_id"
        )
        [total] = self._rows(
            f"SELECT count(*) AS payments, count(*) FILTER (is_alert) AS alerts {where}", window
        )
        return total | {"newest": self._newest(f"{where} AND is_alert", window)}

    def _newest(self, where: str, values: dict[str, Any]) -> list[dict[str, Any]]:
        return self._rows(
            f"SELECT {BASICS} {where} ORDER BY event_time DESC LIMIT {MOST_CONNECTED}", values
        )

    def scores(self) -> dict[str, Any]:
        """How many payments of the last seven days had which score, on the scale of log-odds."""
        rows = self._rows(
            """
            WITH newest AS (
                SELECT max(event_time) AS time FROM payments()
                WHERE event_date = (SELECT max(event_date) FROM payments())
            )
            SELECT least($bars - 1, greatest(0, floor(
                    (ln(probability / (1 - probability)) - $first) / ($last - $first) * $bars
                )))::INTEGER AS bar,
                count(*) AS payments
            FROM (
                SELECT greatest(1e-9, least(1 - 1e-9, fraud_probability)) AS probability
                FROM payments(), newest
                WHERE event_date >= strftime(newest.time - INTERVAL 7 DAY, '%Y-%m-%d')
                  AND event_time > newest.time - INTERVAL 7 DAY
            )
            GROUP BY bar
            """,
            {"bars": SCORE_BARS, "first": LOG_ODDS[0], "last": LOG_ODDS[1]},
        )
        counts = {row["bar"]: row["payments"] for row in rows}
        return {
            "first": LOG_ODDS[0],
            "last": LOG_ODDS[1],
            "payments": [counts.get(bar, 0) for bar in range(SCORE_BARS)],
        }

    def tested(
        self, rule: Rule, reported: list[str], flagged: list[str], closed: datetime
    ) -> dict[str, Any]:
        """What a rule would have done to the payments of each full day in the table.

        A day on which it flags nothing has a row as well. `reported` are the payments known as
        fraud, and `flagged` those with an alert of any detector. Payments from `closed` on can
        still be reported, so they have no outcome. `of_fraud` counts all closed fraud of these
        days, with or without the rule.
        """
        text, values = sql(rule, "rule_")
        rows = self._rows(
            f"""
            WITH known AS (SELECT unnest($reported::VARCHAR[]) AS payment_id),
            seen AS (SELECT unnest($flagged::VARCHAR[]) AS payment_id),
            caught AS (
                SELECT {BASICS}, known.payment_id IS NOT NULL AS is_fraud,
                    is_alert OR seen.payment_id IS NOT NULL AS has_alert,
                    event_time < $closed AS is_closed
                FROM payments() LEFT JOIN known USING (payment_id) LEFT JOIN seen USING (payment_id)
                WHERE {text}
            ),
            calendar AS (
                SELECT DISTINCT (event_time - INTERVAL 4 HOUR)::DATE AS day FROM payments()
                WHERE day >= (SELECT min(event_date)::DATE FROM payments())
            )
            SELECT day, coalesce(is_closed, day + INTERVAL 4 HOUR < $closed) AS is_closed,
                count(payment_id) AS payments,
                count(*) FILTER (is_fraud) AS fraud,
                coalesce(sum(amount) FILTER (is_fraud), 0) AS amount,
                count(*) FILTER (NOT has_alert) AS new_payments,
                count(*) FILTER (is_fraud AND NOT has_alert) AS new_fraud,
                coalesce(sum(amount) FILTER (is_fraud AND NOT has_alert), 0) AS new_amount
            FROM calendar
                LEFT JOIN caught ON (caught.event_time - INTERVAL 4 HOUR)::DATE = calendar.day
            GROUP BY ALL ORDER BY day, is_closed
            """,
            {"reported": reported, "flagged": flagged, "closed": closed, **values},
        )
        [fraud] = self._rows(
            """
            WITH known AS (SELECT unnest($reported::VARCHAR[]) AS payment_id)
            SELECT count(*) AS payments, coalesce(sum(amount), 0) AS amount
            FROM payments() JOIN known USING (payment_id)
            WHERE event_time < $closed
              AND (event_time - INTERVAL 4 HOUR)::DATE
                  >= (SELECT min(event_date)::DATE FROM payments())
            """,
            {"reported": reported, "closed": closed},
        )
        return {
            "conditions": written(rule),
            "text": sentence(rule),
            "days": rows,
            "of_fraud": fraud,
        }

    def examples(self, rule: Rule, reported: list[str], closed: datetime) -> list[dict[str, Any]]:
        """Closed payments that a rule covers: five thefts and five others, the largest ones."""
        text, values = sql(rule, "rule_")
        return self._rows(
            f"""
            WITH known AS (SELECT unnest($reported::VARCHAR[]) AS payment_id)
            SELECT {BASICS}, known.payment_id IS NOT NULL AS is_fraud
            FROM payments() LEFT JOIN known USING (payment_id)
            WHERE {text} AND event_time < $closed
            QUALIFY row_number() OVER (PARTITION BY is_fraud ORDER BY amount DESC, payment_id) <= 5
            ORDER BY is_fraud DESC, amount DESC
            """,
            {"reported": reported, "closed": closed, **values},
        )
