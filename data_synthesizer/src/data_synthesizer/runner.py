"""Moves the simulation with its clock and publishes what happens."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from dataclasses import asdict, dataclass
from typing import Any

from data_synthesizer.clock import Clock
from data_synthesizer.outbox import Outbox
from data_synthesizer.publisher import Publisher
from data_synthesizer.rhythm import day_of, day_start
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import LIVE_DAY, Incident, Simulation

logger = logging.getLogger(__name__)

TICK_SECONDS = 0.1
REPLAY_TICK_SECONDS = 0.02
LARGEST_BATCH = 5_000
FIRST_RETRY_SECONDS, LAST_RETRY_SECONDS = 1.0, 30.0

# After a longer pause (a broker that was down, a laptop that slept) the clock goes on from
# the last published payment. The time of the pause is left out.
LONGEST_LAG_SECONDS = 5.0


@dataclass(slots=True)
class Totals:
    payments: int = 0
    fraud: int = 0
    reports: int = 0
    transactions: int = 0
    publish_errors: int = 0


class Runner:
    def __init__(self, simulation: Simulation, publisher: Publisher, settings: Settings) -> None:
        self.simulation = simulation
        self.publisher = publisher
        self.settings = settings
        self.totals = Totals()
        self.last_error: str | None = None
        self.waiting = False  # for the reader group
        self._live_from = day_start(LIVE_DAY)
        # Everything up to this millisecond is sent, the millisecond itself included
        self.position = day_start(LIVE_DAY - settings.history_days) - 1
        self._lead_ms = round(settings.max_lead_hours * 3_600_000)
        self._read_until = self.position  # by the reader group, as far as this process knows
        self.clock = Clock(self._live_from, settings.speed)
        self._days: dict[int, asyncio.Task[Outbox]] = {}
        self._task: asyncio.Task[None] | None = None

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    @property
    def healthy(self) -> bool:
        """False while Kafka refuses messages, or after the loop ended by itself."""
        ended = self._task is not None and self._task.done()
        return self.last_error is None and not ended

    @property
    def time_ms(self) -> int:
        """Simulated time: the first millisecond with payments that are not sent yet."""
        return self.position + 1

    @property
    def live(self) -> bool:
        """False while the days before the live ones are being published."""
        return self.time_ms >= self._live_from

    def start(self) -> None:
        if not self.running:
            self.last_error = None
            self._task = asyncio.create_task(self._run(), name="simulation")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
            self.last_error = None
        await self.publisher.stop()

    def add(self, kind: str, attacks: int, minutes: int) -> Incident:
        """Start an incident now. Messages already sent stay as they are."""
        incident = Incident(kind, max(self.position, self.clock.now()), attacks, minutes)
        self.simulation.incidents.append(incident)
        self._days.clear()
        return incident

    async def _run(self) -> None:
        delay = FIRST_RETRY_SECONDS
        while True:
            try:
                self._resume(await self.publisher.start())
                while True:
                    began = time.monotonic()
                    await self._advance()
                    self.last_error, delay = None, FIRST_RETRY_SECONDS
                    tick = TICK_SECONDS if self.live else REPLAY_TICK_SECONDS
                    await asyncio.sleep(max(0.0, tick - (time.monotonic() - began)))
            except Exception as error:
                self.totals.publish_errors += 1
                self.last_error = f"{type(error).__name__}: {error}"
                logger.warning("Kafka took no messages, next try in %.0f s: %s", delay, error)
                await self.publisher.stop()
                await asyncio.sleep(delay)
                delay = min(delay * 2, LAST_RETRY_SECONDS)

    def _resume(self, stored: dict[str, Any] | None) -> None:
        """Go on from the clock in Kafka. It is right also when a commit's answer was lost."""
        if stored is not None:
            if stored["simulation"] != self.simulation.parameters:
                raise RuntimeError(
                    f"Kafka holds payments of another simulation: {stored['simulation']}. Use "
                    "its settings, or remove the volumes and start again"
                )
            incidents = [Incident(**incident) for incident in stored["incidents"]]
            if incidents != self.simulation.incidents[: len(incidents)]:
                self.simulation.incidents[:] = incidents
                self._days.clear()
            self.position = stored["time_ms"]
            # The group may be as far behind as the limit allows. `_limit` asks before the
            # next payment goes out.
            self._read_until = self.position - self._lead_ms
        self.clock.change(time_ms=max(self.position, self._live_from))

    async def _advance(self) -> None:
        """Publish what happened since the last tick, or the next piece of the history."""
        if self.live:
            until = self.clock.now()
            if until - self.position > LONGEST_LAG_SECONDS * 1000 * self.clock.speed:
                self.clock.change(time_ms=self.position)
                return
        else:
            until = self._live_from - 1
        limit = await self._limit()
        self.waiting = limit <= self.position
        day = day_of(self.time_ms)
        until = min(until, limit, day_start(day + 1) - 1)
        if until <= self.position:
            return
        outbox = await self._outbox(day)
        rows, reached = outbox.between(self.position, until, LARGEST_BATCH)
        clock = {
            "time_ms": reached,
            "simulation": self.simulation.parameters,
            "incidents": [asdict(incident) for incident in self.simulation.incidents],
        }
        await self.publisher.publish(outbox, rows, clock)
        was_live, self.position = self.live, reached
        if self.live and not was_live:
            self.clock.change(time_ms=reached)
        self._count(outbox, rows)

    async def _limit(self) -> int:
        """The time up to which payments may go out now.

        A stream that is behind reads one partition further than another, so its payments come
        out of order. The limit bounds by how much: the lead over the slowest partition.
        """
        if not self.settings.reader_group:
            return day_start(day_of(self.time_ms) + 1)
        if self.position > self._read_until + self._lead_ms // 12:
            self._read_until = await self.publisher.read_until() or self._read_until
        # The group's progress shows when it has finished a transaction. With small ones the
        # limit moves on while there is still something to read.
        return min(self._read_until + self._lead_ms, self.position + self._lead_ms // 6)

    async def _outbox(self, day: int) -> Outbox:
        """The messages of a day. The next day is prepared in a thread before it begins."""
        for number in (day, day + 1):
            if number not in self._days:
                self._days[number] = asyncio.create_task(
                    asyncio.to_thread(Outbox.of, self.simulation, number, self.settings)
                )
        for number in [number for number in self._days if number < day]:
            del self._days[number]
        return await self._days[day]

    def _count(self, outbox: Outbox, rows: slice) -> None:
        payments = outbox.topics[rows].count(self.settings.payments_topic)
        self.totals.payments += payments
        self.totals.reports += len(outbox.topics[rows]) - payments
        self.totals.fraud += int(outbox.is_fraud[rows].sum())
        self.totals.transactions += 1
