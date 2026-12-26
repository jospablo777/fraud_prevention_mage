"""How fast the stack is, from the times that it stores next to every payment.

`published_at` is the time of the message in Kafka, `scored_at` the time of its score, and
`stored_at` the time at which PostgreSQL got the alert. All three come from one clock.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any

from data_synthesizer.rhythm import day_start
from data_synthesizer.simulation import LIVE_DAY
from fraud_bench.stack import QUIET_SECONDS, Stack

TENTHS = 200  # of a second after a crash that `outage` looks at one by one


def replay(stack: Stack) -> dict[str, Any]:
    """The days before the live ones, which arrive faster than the stream scores them."""
    live = datetime.fromtimestamp(day_start(LIVE_DAY) / 1000, UTC)
    [row] = stack.lake(
        """
        SELECT count(*) AS payments,
               epoch(max(scored_at) - min(scored_at)) AS seconds,
               epoch(max(published_at) - min(published_at)) AS published_in,
               epoch(min(scored_at) - min(published_at)) AS first_score_after
        FROM scored_payments WHERE event_time < $live
        """,
        live=live,
    ).fetchall()
    payments, seconds, published, first = row
    return {
        "payments": payments,
        "seconds": round(seconds, 1),
        "payments_per_second": round(payments / seconds),
        "published_in_seconds": round(published, 1),
        "first_score_after_seconds": round(first, 1),
    }


def latency(stack: Stack, speed: float, seconds: float) -> dict[str, Any]:
    """Time from the message to the score and to the analysts, at a speed of the simulation."""
    usual = stack.simulator("GET", "/status")["speed"]
    stack.simulator("PUT", "/speed", speed=speed)
    time.sleep(3)
    begin = datetime.now(UTC)
    time.sleep(seconds)
    end = datetime.now(UTC)
    stack.simulator("PUT", "/speed", speed=usual)
    time.sleep(QUIET_SECONDS)
    [scores] = stack.lake(
        """
        SELECT count(*), quantile_cont(ms, [0.5, 0.95, 0.99]), max(ms) FROM (
            SELECT epoch_ms(scored_at) - epoch_ms(published_at) AS ms
            FROM scored_payments WHERE published_at BETWEEN $begin AND $end
        )
        """,
        begin=begin,
        end=end,
    ).fetchall()
    payments, (p50, p95, p99), longest = scores
    waits = _alert_waits(stack, begin, end)
    return {
        "speed": speed,
        "payments_per_second": round(payments / seconds, 1),
        "score_ms": {"p50": round(p50), "p95": round(p95), "p99": round(p99), "max": longest},
        "alerts": len(waits),
        "alert_ms": {
            "p50": round(1000 * waits[len(waits) // 2]),
            "p95": round(1000 * waits[int(len(waits) * 0.95)]),
        }
        if waits
        else None,
    }


def outage(stack: Stack, since: datetime) -> dict[str, Any]:
    """The longest time without a score between a moment, such as that of a crash, and now.

    Payments have to flow at that moment. The gap starts with the last score before it.
    `waits_ms` has the longest wait of the payments of each tenth of a second after it.
    """
    now = datetime.now(UTC)
    stack.pause()  # so that every score until now is in the lake
    stack.simulator("POST", "/start")
    [(longest, slowest)] = stack.lake(
        """
        WITH batches AS (
            SELECT scored_at, max(epoch_ms(scored_at) - epoch_ms(published_at)) AS waited
            FROM scored_payments
            WHERE scored_at BETWEEN $begin - INTERVAL 5 SECONDS AND $end GROUP BY scored_at
        ),
        gaps AS (
            SELECT scored_at, waited,
                   epoch(scored_at - lag(scored_at) OVER (ORDER BY scored_at)) AS gap
            FROM batches
        )
        SELECT max(gap), max(waited) / 1000 FROM gaps WHERE scored_at >= $begin
        """,
        begin=since,
        end=now,
    ).fetchall()
    alerts = _alert_waits(stack, since, now)
    waits = dict(
        stack.lake(
            """
            SELECT floor(epoch(published_at - $begin) * 10)::INT AS tenth,
                   max(epoch_ms(scored_at) - epoch_ms(published_at)) AS waited
            FROM scored_payments WHERE published_at >= $begin GROUP BY tenth
            """,
            begin=since,
        ).fetchall()
    )
    return {
        "seconds_without_scores": round(longest, 2),
        "longest_wait_for_a_score": round(slowest, 2),
        "longest_wait_for_an_alert": round(alerts[-1], 2) if alerts else None,
        "waits_ms": [waits.get(tenth) for tenth in range(TENTHS)],
    }


def _alert_waits(stack: Stack, begin: datetime, end: datetime) -> list[float]:
    """Seconds from the message of each flagged payment to its row in PostgreSQL, sorted."""
    published = stack.lake(
        """
        SELECT payment_id, epoch(published_at) FROM scored_payments
        WHERE is_alert AND published_at BETWEEN $begin AND $end
        """,
        begin=begin,
        end=end,
    ).fetchall()
    stored = dict(stack.database("SELECT payment_id, extract(epoch FROM stored_at) FROM alerts"))
    return sorted(float(stored[name]) - at for name, at in published if name in stored)
