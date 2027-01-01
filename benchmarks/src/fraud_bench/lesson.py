"""Plays a lesson of the lab as a visitor does, and expects the monitor to name its cause."""

from __future__ import annotations

import os
import time
from datetime import UTC, date, datetime
from typing import Any

import httpx2

from data_synthesizer.rhythm import day_start
from fraud_bench.stack import Stack


def play(stack: Stack, name: str, cause: str, seconds: float) -> dict[str, Any]:
    """Starts a scenario and waits for the first verdict with `cause`.

    `problems` is not empty if a day before the verdict has a finding, or if the pages say
    something else than the database.
    """
    began = time.monotonic()
    _wait(lambda: len(_verdicts(stack)), "The monitor has no verdict", began + seconds)
    lesson = stack.simulator("POST", f"/scenarios/{name}/start")
    starts = datetime.fromtimestamp(day_start(lesson["first_day"]) / 1000, UTC).date()
    days = _wait(
        lambda: [
            day for day, causes in _verdicts(stack).items() if day >= starts and cause in causes
        ],
        f"The monitor did not name {cause}",
        began + seconds,
    )
    first = min(days)
    problems = [
        f"{day} already has {causes}"
        for day, causes in _verdicts(stack).items()
        if causes and day < first
    ]
    if cause not in _on_the_pages().get(first, ()):
        problems.append(f"The pages do not show {cause} on {first}")
    return {
        "lesson": lesson["title"],
        "cause": cause,
        "found_on": first.isoformat(),
        "seconds": round(time.monotonic() - began),
        "problems": problems,
    }


def _verdicts(stack: Stack) -> dict[date, list[str]]:
    """The causes that the monitor named, by day. Empty before its first run."""
    [[exists]] = stack.database("SELECT to_regclass('monitoring.reports') IS NOT NULL")
    if not exists:
        return {}
    rows = stack.database("SELECT day, findings FROM monitoring.days ORDER BY day")
    return {day: [one["cause"] for one in findings] for day, findings in rows}


def _on_the_pages() -> dict[date, list[str]]:
    shown = httpx2.get(f"{os.environ['WATCH_URL']}/api/monitor").raise_for_status().json()
    return {
        date.fromisoformat(day): [one["cause"] for one in findings]
        for day, findings in zip(shown["days"], shown["findings"], strict=True)
    }


def _wait(ready: Any, otherwise: str, deadline: float) -> Any:
    while not (found := ready()):
        if time.monotonic() > deadline:
            raise TimeoutError(otherwise)
        time.sleep(2)
    return found
