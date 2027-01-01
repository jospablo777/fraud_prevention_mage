"""What became of every theft. No bank can know that, but a simulated one does."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta
from typing import Any

import httpx2
from starlette.concurrency import run_in_threadpool

from model_watch.store import DAY_STARTS_AT, Store

AT_ONCE = 2  # days that the simulator computes side by side, because its memory is small
OUTCOMES = ("thefts", "found", "by_rule", "reported", "missed_euros")


class Truth:
    """Puts the thefts of the simulated bank next to the alerts and the reports.

    A day that is over never changes, so the simulator computes it once.
    """

    def __init__(self, simulator: httpx2.AsyncClient, store: Store) -> None:
        self._simulator = simulator
        self._store = store
        self._stolen: dict[date, list[dict[str, Any]]] = {}
        self._turn = asyncio.Semaphore(AT_ONCE)

    async def last(self, days: int) -> dict[str, Any]:
        """The last days that the monitor has judged, as one list per scheme and outcome."""
        judged = await run_in_threadpool(self._store.judged, days)
        if not judged:
            return {"days": [], "schemes": {}}
        answer = await self._simulator.get("/status")
        status = answer.raise_for_status().json()
        time = datetime.fromisoformat(status["simulated_time"]) - timedelta(hours=DAY_STARTS_AT)
        number = {day: status["day"] - (time.date() - day).days for day in judged}
        await asyncio.gather(*(self._learn(day, number[day]) for day in judged))
        stolen = {day: self._stolen[day] for day in judged}
        names = [payment["payment_id"] for payments in stolen.values() for payment in payments]
        alerts, reported = await run_in_threadpool(self._store.outcomes, names)
        return {"days": judged, "schemes": counted(stolen, alerts, reported)}

    async def _learn(self, day: date, number: int) -> None:
        async with self._turn:
            if day in self._stolen:
                return
            wanted = {"only_fraud": True, "limit": 10_000}
            answer = await self._simulator.get(f"/days/{number}", params=wanted)
            names = ("payment_id", "card_id", "amount", "scheme")
            self._stolen[day] = [
                {name: payment[name] for name in names}
                for payment in answer.raise_for_status().json()["sample"]
            ]


def counted(
    stolen: Mapping[date, Iterable[Mapping[str, Any]]],
    alerts: Mapping[str, set[str]],
    reported: set[str],
) -> dict[str, dict[str, list[float]]]:
    """How many thefts of each scheme were found, by day. A theft is a card on a day.

    `by_rule` counts those that only the rule for bots has found.
    """
    schemes: dict[str, dict[str, list[float]]] = {}
    for place, payments in enumerate(stolen.values()):
        thefts: dict[tuple[str, str], list[Mapping[str, Any]]] = defaultdict(list)
        for payment in payments:
            thefts[payment["scheme"], payment["card_id"]].append(payment)
        for (scheme, _), theft in thefts.items():
            columns = schemes.setdefault(scheme, {name: [0] * len(stolen) for name in OUTCOMES})
            detectors = set().union(*(alerts.get(one["payment_id"], set()) for one in theft))
            columns["thefts"][place] += 1
            columns["found"][place] += "model" in detectors
            columns["by_rule"][place] += bool(detectors) and "model" not in detectors
            columns["reported"][place] += any(one["payment_id"] in reported for one in theft)
            missed = sum(one["amount"] for one in theft if one["payment_id"] not in alerts)
            columns["missed_euros"][place] = round(columns["missed_euros"][place] + missed, 2)
    return schemes
