"""Queries over the Delta table of scored payments.

The payments carry simulated time, which runs faster than the clock on the wall. `now` is
the time of the newest payment, and every period ends there.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

# Edges between the bands of predicted probability in the reliability chart.
BANDS = (0.001, 0.01, 0.1, 0.5, 0.9)


class NoPayments(LookupError):
    """The table holds no payment yet."""


class Lake:
    """Read-only. Each query sees the newest version of the table."""

    def __init__(self, root: str) -> None:
        self.path = Path(root) / "scored_payments"
        self._database = duckdb.connect()
        # GLOBAL, because each query runs in a session of its own.
        self._database.execute("SET GLOBAL TimeZone = 'UTC'")
        self._database.execute("LOAD delta")

    @property
    def ready(self) -> bool:
        """False until the stream created the table, which is empty at first."""
        return any((self.path / "_delta_log").glob("*.json"))

    def _query(
        self, sql: str, tables: dict[str, pa.Table] | None = None, **values: Any
    ) -> pa.Table:
        """Run SQL in which `scored_payments` stands for the Delta table.

        The table has a folder per day. A condition on `event_date` skips the others.
        """
        with self._database.cursor() as cursor:
            for name, table in (tables or {}).items():
                cursor.register(name, table)
            path = str(self.path).replace("'", "''")
            query = sql.replace("scored_payments", f"delta_scan('{path}')")
            return cursor.sql(query, params=values).to_arrow_table()

    def now(self) -> datetime:
        """The time of the newest payment.

        The stream writes the files of a new day up to a second before it commits them. Until
        then the day has a folder, but the table has no payments of it, and the day before counts.
        """
        for folder in sorted(self.path.glob("event_date=*"), reverse=True):
            [newest] = self._query(
                "SELECT max(event_time) AS time FROM scored_payments WHERE event_date = $day",
                day=folder.name.removeprefix("event_date="),
            ).to_pylist()
            if newest["time"]:
                return newest["time"]
        raise NoPayments

    def summary(self, since: datetime) -> dict[str, Any]:
        """Totals of a period, and how long its newest payments waited for their score."""
        return self._query(
            """
            SELECT
                count(*) AS payments,
                coalesce(sum(amount), 0) AS amount,
                count(DISTINCT card_id) AS cards,
                count(*) FILTER (is_alert) AS alerts,
                coalesce(sum(amount) FILTER (is_alert), 0) AS amount_flagged,
                list_aggregate(
                    arg_max(epoch_ms(scored_at) - epoch_ms(published_at), scored_at, 100),
                    'median'
                ) AS score_ms
            FROM scored_payments WHERE event_date >= $day AND event_time > $since
            """,
            day=_day(since),
            since=since,
        ).to_pylist()[0]

    def per_hour(self, since: datetime, until: datetime) -> list[dict[str, Any]]:
        """Payments in each full hour of a period. A part of an hour would look like a drop."""
        return self._query(
            """
            SELECT strftime(date_trunc('hour', event_time), '%Y-%m-%dT%H:%M:%S') AS time,
                   count(*) AS payments
            FROM scored_payments
            WHERE event_date >= $day
              AND event_time >= date_trunc('hour', $since - INTERVAL 1 MICROSECOND)
                                + INTERVAL 1 HOUR
              AND event_time < date_trunc('hour', $until)
            GROUP BY time ORDER BY time
            """,
            day=_day(since),
            since=since,
            until=until,
        ).to_pylist()

    def cities(self, since: datetime) -> list[dict[str, Any]]:
        """Payments and alerts by the city of the shop. Online payments count at the buyer's."""
        return self._query(
            """
            SELECT city, country,
                   any_value(latitude) AS latitude, any_value(longitude) AS longitude,
                   count(*) AS payments, count(*) FILTER (is_alert) AS alerts
            FROM scored_payments WHERE event_date >= $day AND event_time > $since
            GROUP BY city, country ORDER BY payments DESC
            """,
            day=_day(since),
            since=since,
        ).to_pylist()

    def history(self, field: str, value: str, until: datetime, limit: int) -> list[dict[str, Any]]:
        """The last payments of a card (`card_id`) or a device (`device_id`)."""
        if field not in ("card_id", "device_id"):
            raise ValueError(f"No history by {field}")
        rows = self._query(
            f"""
            SELECT payment_id, event_time, strftime(event_time, '%Y-%m-%dT%H:%M:%S') AS time,
                   card_id, amount, merchant_id, category, channel, device_id, city, country,
                   latitude, longitude, fraud_probability, is_alert
            FROM scored_payments
            WHERE {field} = $value AND event_time <= $until
            ORDER BY event_time DESC LIMIT $limit
            """,
            value=value,
            until=until,
            limit=limit,
        ).to_pylist()
        return rows[::-1]

    def payment(self, payment_id: str, time: datetime) -> dict[str, Any] | None:
        """A payment with all its features."""
        rows = self._query(
            "SELECT * FROM scored_payments WHERE event_date = $day AND payment_id = $payment_id",
            day=_day(time),
            payment_id=payment_id,
        ).to_pylist()
        return rows[0] if rows else None

    def columns(self, names: Sequence[str], since: datetime) -> pa.Table:
        """Some columns of a period, to compare with the days the model was trained on."""
        return self._query(
            f"""
            SELECT {", ".join(names)} FROM scored_payments
            WHERE event_date >= $day AND event_time > $since
            """,
            day=_day(since),
            since=since,
        )

    def outcomes(self, reports: pa.Table, since: datetime, until: datetime) -> dict[str, Any]:
        """Alerts against reported fraud, over the payments of a period."""
        return self._query(
            """
            SELECT
                count(*) AS payments,
                count(*) FILTER (is_alert) AS alerts,
                count(r.payment_id) AS fraud,
                count(r.payment_id) FILTER (is_alert) AS caught,
                coalesce(sum(amount) FILTER (is_alert AND r.payment_id IS NOT NULL), 0)
                    AS amount_caught,
                coalesce(sum(amount) FILTER (NOT is_alert AND r.payment_id IS NOT NULL), 0)
                    AS amount_missed
            FROM scored_payments AS s LEFT JOIN reports AS r USING (payment_id)
            WHERE event_date >= $day AND event_time > $since AND event_time <= $until
            """,
            {"reports": reports},
            day=_day(since),
            since=since,
            until=until,
        ).to_pylist()[0]

    def reliability(
        self, reports: pa.Table, since: datetime, until: datetime
    ) -> list[dict[str, Any]]:
        """Predicted probability against the share later reported as fraud, by band."""
        return self._query(
            """
            SELECT
                len(list_filter($bands, lambda edge: fraud_probability >= edge)) AS band,
                count(*) AS payments,
                avg(fraud_probability) AS predicted,
                count(r.payment_id) / count(*) AS reported
            FROM scored_payments AS s LEFT JOIN reports AS r USING (payment_id)
            WHERE event_date >= $day AND event_time > $since AND event_time <= $until
            GROUP BY band ORDER BY band
            """,
            {"reports": reports},
            bands=list(BANDS),
            day=_day(since),
            since=since,
            until=until,
        ).to_pylist()

    def what_if(
        self, reports: pa.Table, costs: Sequence[float], since: datetime, until: datetime
    ) -> list[dict[str, Any]]:
        """Alerts per day and fraud found, had each review cost been in force.

        Every payment keeps its expected loss, so the table can answer this for any limit.
        """
        return self._query(
            """
            WITH settled AS (
                SELECT expected_loss, r.payment_id IS NOT NULL AS fraud
                FROM scored_payments AS s LEFT JOIN reports AS r USING (payment_id)
                WHERE event_date >= $day AND event_time > $since AND event_time <= $until
            ),
            period AS (SELECT count(*) FILTER (fraud) AS fraud FROM settled)
            SELECT
                review_cost,
                count(*) FILTER (expected_loss > review_cost) / $days AS alerts_per_day,
                count(*) FILTER (expected_loss > review_cost AND settled.fraud)
                    / nullif(any_value(period.fraud), 0) AS recall,
                count(*) FILTER (expected_loss > review_cost AND settled.fraud)
                    / nullif(count(*) FILTER (expected_loss > review_cost), 0) AS precision
            FROM settled, period, (SELECT unnest($costs) AS review_cost)
            GROUP BY review_cost ORDER BY review_cost
            """,
            {"reports": reports},
            costs=list(costs),
            days=(until - since) / timedelta(days=1),
            day=_day(since),
            since=since,
            until=until,
        ).to_pylist()

    def schemes(self, truth: pa.Table, alerts: pa.Table, reports: pa.Table) -> list[dict[str, Any]]:
        """What became of the simulated fraud, by scheme. Payments not scored yet stay out."""
        return self._query(
            """
            WITH found AS (
                SELECT payment_id, bool_or(detector = 'model') AS model,
                       bool_or(detector = 'card_testing') AS device
                FROM alerts GROUP BY payment_id
            )
            SELECT
                t.scheme,
                count(*) AS payments,
                sum(t.amount) AS amount,
                count(*) FILTER (f.model) AS by_model,
                count(*) FILTER (f.device AND NOT f.model) AS by_device_only,
                count(*) FILTER (f.payment_id IS NULL) AS missed,
                count(r.payment_id) AS reported
            FROM truth AS t
            JOIN scored_payments AS s USING (payment_id)
            LEFT JOIN found AS f USING (payment_id)
            LEFT JOIN reports AS r USING (payment_id)
            GROUP BY t.scheme ORDER BY payments DESC
            """,
            {"truth": truth, "alerts": alerts, "reports": reports},
        ).to_pylist()

    def storage(self) -> dict[str, int]:
        """Size of the table on disk, files waiting for deletion included."""
        files = list(self.path.rglob("*.parquet"))
        return {"files": len(files), "bytes": sum(file.stat().st_size for file in files)}


def days_before(now: datetime, days: float) -> datetime:
    return now - timedelta(days=days)


def _day(time: datetime) -> str:
    return time.strftime("%Y-%m-%d")
