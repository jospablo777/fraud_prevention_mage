"""Compares the stores with what the simulation must have put there.

The payments follow from the settings of the bank and from what somebody has started there.
So this module makes the same ones again, runs the blocks of the pipeline on them in one
process, without Kafka, and expects the same rows in the lake and in PostgreSQL. A payment
that was lost, stored twice or compared with the wrong past shows up as a difference.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa

from data_synthesizer.changes import Change
from data_synthesizer.rhythm import DAY_MS, day_of, day_start
from data_synthesizer.simulation import LIVE_DAY, Incident, Simulation
from fraud_bench.stack import Stack
from fraud_prevention_pipeline.blocks import block

type Rows = list[dict[str, Any]]

# These come from the clock on the wall.
NOT_COMPARED = {"published_at", "scored_at"}
# The check runs next to the whole system. With six hours of payments at a time it needs 0.4 GB,
# with a day 0.7 GB.
PART_MS = DAY_MS // 4


def check(stack: Stack) -> dict[str, Any]:
    """`problems` is empty if the stores hold every row once, with the right values.

    Simulated time stands still meanwhile. A changed cost of a review would move the alerts,
    so the check asks for a stack that still has the cost of the scorecard.
    """
    with stack.paused() as until:
        return _compare_all(stack, until)


def _compare_all(stack: Stack, until: datetime) -> dict[str, Any]:
    costs = stack.lake("SELECT DISTINCT review_cost FROM scored_payments").fetchall()
    if len(costs) > 1:
        raise SystemExit("Somebody changed the cost of a review. Check a stack without that")
    bank = stack.simulator("GET", "/world")["settings"]
    first_day = LIVE_DAY - bank.pop("history_days")
    simulation = simulated(stack, bank)
    days = range(first_day, day_of(_ms(until)) + 1)
    first_date = _first_kept_date(stack)
    kept_from = datetime.fromisoformat(f"{first_date}T00:00:00Z")
    expected = Expected()
    payments = dict.fromkeys(
        ("expected", "stored", "missing", "unexpected", "repeated", "different"), 0
    )
    examples: list[str] = []
    reported: set[str] = set()
    for day in days:
        reported |= {
            report["payment_id"]
            for report in simulation.reports(day).messages()
            if datetime.fromisoformat(report["reported_at"]) < until
        }
        made = simulation.payments(day)
        for start in range(day_start(day), min(day_start(day + 1), _ms(until)), PART_MS):
            end = min(start + PART_MS, _ms(until))
            part = made[(made.time_ms >= start) & (made.time_ms < end)]
            rows = expected.score(list(part.messages(simulation.world)), now=start)
            kept = [row for row in rows if row["event_date"] >= first_date]
            if kept:
                found = _compare(stack, kept, max(_time(start), kept_from), _time(end))
                examples += found.pop("examples")
                payments = {name: payments[name] + found[name] for name in payments}
    # Rows from a time without payments were in none of the periods.
    [(stored,)] = stack.lake(
        "SELECT count(*) FROM scored_payments WHERE event_date >= $first", first=first_date
    ).fetchall()
    payments["unexpected"] += stored - payments["stored"]
    payments["stored"] = stored
    alerts = _sets(stack, "alerts", "alert_id", expected.alerts)
    reports = _sets(stack, "fraud_reports", "payment_id", reported)
    problems = [
        f"{count} {name} {kind}"
        for name, counts in (("payments", payments), ("alerts", alerts), ("reports", reports))
        for kind, count in counts.items()
        if kind not in ("expected", "stored") and count
    ]
    return {
        "until": until.isoformat(),
        "days": len(days),
        "payments": payments,
        "alerts": alerts,
        "reports": reports,
        "problems": problems + [f"payment {name}" for name in examples[:5]],
    }


def simulated(stack: Stack, bank: dict[str, Any]) -> Simulation:
    """The bank of the simulator, with everything that somebody did to it."""
    incidents = stack.simulator("GET", "/status")["incidents"]
    changes = stack.simulator("GET", "/changes?reveal=true")
    return Simulation(
        **bank,
        incidents=[
            Incident(
                kind=incident["kind"],
                start_ms=_ms(datetime.fromisoformat(incident["started_at"])),
                attacks=incident["attacks"],
                minutes=incident["minutes"],
            )
            for incident in incidents
        ],
        changes=[
            Change(
                kind=change["kind"],
                start_day=_day(change["starts_at"]),
                strength=change["strength"],
                shape=change["shape"],
                days=change["days"],
                end_day=change["ends_at"] and _day(change["ends_at"]),
            )
            for change in changes
        ],
    )


class Expected:
    """The blocks of the streams, called one after the other."""

    def __init__(self) -> None:
        self._features = block("card_features")
        self._score = block("score_payments")
        self._by_device = block("payments_by_device")
        self._rule = block("card_testing")
        self._profiles: dict[str, Any] = {}
        self._devices: dict[str, Any] = {}
        self._timers: dict[str, int] = {}
        self.alerts: set[str] = set()

    def score(self, payments: Rows, now: int) -> Rows:
        """`now` is a time after the payments of the last call and less than a day before these."""
        place = {"partition": 0, "offset": 0, "time": now}
        messages = [{"data": p, "metadata": {"key": p["card_id"], **place}} for p in payments]
        scored = self._score(self._features(messages, state=self._profiles))
        devices = [message["data"] for message in self._by_device(scored)]
        # The rule asks the engine to wake it when it may forget a device.
        due = {device: time for device, time in self._timers.items() if time <= now}
        for device in due:
            del self._timers[device]
        memory = {"state": self._devices, "timers": self._timers, "fired": due, "watermark": now}
        found = self._rule(devices, **memory)
        rows = [message["data"] for message in scored]
        self.alerts |= {message["data"]["alert_id"] for message in found}
        self.alerts |= {f"model:{row['payment_id']}" for row in rows if row["is_alert"]}
        return rows


def _compare(stack: Stack, rows: Rows, begin: datetime, end: datetime) -> dict[str, Any]:
    """The rows of a period in the lake against the expected ones."""
    names = [name for name in rows[0] if name not in NOT_COMPARED]
    stack.register("expected", pa.Table.from_pylist([{n: row[n] for n in names} for row in rows]))
    differs = " OR ".join(
        f"s.{name} IS DISTINCT FROM e.{name}{'::TIMESTAMPTZ' if name == 'event_time' else ''}"
        for name in names
    )
    counts = stack.lake(
        f"""
        WITH stored AS (
            SELECT * FROM scored_payments
            WHERE event_date BETWEEN $first AND $last
              AND event_time >= $begin AND event_time < $end
        ),
        pairs AS (
            SELECT coalesce(e.payment_id, s.payment_id) AS payment_id,
                   s.payment_id IS NULL AS missing,
                   e.payment_id IS NULL AS unexpected,
                   NOT missing AND NOT unexpected AND ({differs}) AS different
            FROM expected AS e FULL JOIN stored AS s ON s.payment_id = e.payment_id
        )
        SELECT count(*) FILTER (NOT missing) AS stored,
               count(*) FILTER (missing) AS missing,
               count(*) FILTER (unexpected) AS unexpected,
               count(*) FILTER (NOT missing) - count(DISTINCT payment_id) FILTER (NOT missing)
                   AS repeated,
               count(*) FILTER (different) AS different,
               coalesce(list(payment_id) FILTER (missing OR unexpected OR different), [])[:5]
                   AS examples
        FROM pairs
        """,
        first=begin.date().isoformat(),
        last=end.date().isoformat(),
        begin=begin,
        end=end,
    )
    [found] = counts.fetchall()
    return {"expected": len(rows)} | dict(zip(counts.columns, found, strict=True))


def _sets(stack: Stack, table: str, key: str, expected: set[str]) -> dict[str, int]:
    """The keys are primary, so PostgreSQL holds each of them once."""
    stored = {row[0] for row in stack.database(f"SELECT {key} FROM {table}")}
    return {
        "expected": len(expected),
        "stored": len(stored),
        "missing": len(expected - stored),
        "unexpected": len(stored - expected),
    }


def _first_kept_date(stack: Stack) -> str:
    """The oldest date that the housekeeping leaves in the lake."""
    dates = sorted(folder.name.removeprefix("event_date=") for folder in stack.days())
    return dates[max(0, len(dates) - int(os.environ["LAKE_RETENTION_DAYS"]))]


def _day(time: str) -> int:
    return day_of(_ms(datetime.fromisoformat(time)))


def _ms(time: datetime) -> int:
    return round(time.timestamp() * 1000)


def _time(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, UTC)
