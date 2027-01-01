"""Moves the simulation with its clock and publishes what happens."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from dataclasses import asdict, dataclass, replace
from typing import Any

from data_synthesizer.changes import Change
from data_synthesizer.clock import Clock
from data_synthesizer.outbox import Batch, Outbox
from data_synthesizer.publisher import Publisher
from data_synthesizer.rhythm import day_of, day_start
from data_synthesizer.scenario import Scenario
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
        self.live_from = day_start(LIVE_DAY)  # the days before it go out at full speed
        self.history_days = settings.history_days
        # Everything up to this millisecond is sent, the millisecond itself included
        self.position = day_start(LIVE_DAY - self.history_days) - 1
        # Everything up to this one is sent or on its way
        self._taken = self.position
        self._lead_ms = round(settings.max_lead_hours * 3_600_000)
        self._read_until = self.position  # by the reader group, as far as this process knows
        self.clock = Clock(self.live_from, settings.speed)
        self.scenario = ""  # title of the last one loaded
        self._known = False  # what the clock in Kafka says about incidents and changes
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
    def connecting(self) -> bool:
        """True until Kafka has told where the simulation stands."""
        return self.running and not self._known

    @property
    def time_ms(self) -> int:
        """Simulated time: the first millisecond with payments that are not sent yet."""
        return self.position + 1

    @property
    def live(self) -> bool:
        """False while days are being published at full speed."""
        return self.time_ms >= self.live_from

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
        """Start an incident now, after the messages that are sent or on their way.

        During the first replay it waits for the live payments. The days before them show what
        is usual.
        """
        incident = Incident(kind, max(self._taken, day_start(LIVE_DAY)), attacks, minutes)
        self.simulation.incidents.append(incident)
        self._days.clear()
        return incident

    @property
    def next_day(self) -> int:
        """The first live day of which nothing is on its way. Changes start and end on such days."""
        return max(day_of(self._taken) + 1, LIVE_DAY)

    def change(self, change: Change) -> int:
        """Start a change on `next_day` or later. Returns its number."""
        self.simulation.changes.append(change)
        self._days.clear()
        return len(self.simulation.changes) - 1

    def alter(self, number: int, **values: Any) -> None:
        """Give a change an end on `next_day` or later, or stop hiding it."""
        self.simulation.changes[number] = replace(self.simulation.changes[number], **values)
        self._days.clear()

    def skip(self, days: int) -> None:
        """Publish the rest of the day and `days - 1` more at full speed."""
        self.live_from = day_start(day_of(max(self.time_ms, self.live_from)) + days)

    def end_changes(self) -> None:
        """From `next_day` on no change is in force, planned ones included."""
        for number, change in enumerate(self.simulation.changes):
            self.alter(number, end_day=min(change.end_day or self.next_day, self.next_day))

    def load(self, scenario: Scenario, first_day: int | None = None) -> None:
        """Do what a scenario says, from `next_day` on. It replaces the changes in force."""
        first_day = self.next_day if first_day is None else first_day
        self.end_changes()
        self.simulation.changes += scenario.changes_from(first_day)
        self.simulation.incidents += scenario.incidents_from(first_day)
        self._days.clear()
        self.scenario = scenario.title
        if scenario.speed is not None:
            self.clock.change(speed=scenario.speed)
        if scenario.skip_days:
            self.live_from = max(self.live_from, day_start(first_day + scenario.skip_days))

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
            self.position = self._taken = stored["time_ms"]
            if not self._known:
                self._remember(stored)
            # The group may be as far behind as the limit allows. `_limit` asks before the
            # next payment goes out.
            self._read_until = self.position - self._lead_ms
        elif not self._known and (scenario := self.settings.first_scenario()):
            self.load(scenario, LIVE_DAY)
        self._known = True
        self.clock.change(time_ms=max(self.position, self.live_from))

    def _remember(self, stored: dict[str, Any]) -> None:
        """Take over what an earlier process knew about the bank.

        Somebody may have started more while this one had no broker. That comes after the
        stored ones, and not before the next day, because the days until then are sent.
        """
        bank, next_day = self.simulation, self.next_day
        bank.incidents[:] = [Incident(**one) for one in stored["incidents"]] + [
            replace(one, start_ms=max(one.start_ms, self.position)) for one in bank.incidents
        ]
        bank.changes[:] = [Change(**one) for one in stored.get("changes", [])] + [
            replace(one, start_day=max(one.start_day, next_day)) for one in bank.changes
        ]
        self.history_days = stored.get("history_days", self.history_days)
        self.live_from = max(self.live_from, stored.get("live_from", 0))
        self.scenario = self.scenario or stored.get("scenario", "")
        self._days.clear()

    async def _advance(self) -> None:
        """Publish what happened since the last tick, or the next piece of the history."""
        if self.live:
            until = self.clock.now()
            if until - self.position > LONGEST_LAG_SECONDS * 1000 * self.clock.speed:
                self.clock.change(time_ms=self.position)
                return
        else:
            until = self.live_from - 1
        limit = await self._limit()
        self.waiting = limit <= self.position
        day = day_of(self.time_ms)
        until = min(until, limit, day_start(day + 1) - 1)
        if until <= self.position:
            return
        # While the day is made and the batch is on its way, somebody may start something. It
        # is not in this batch, so it has to begin after it.
        self._taken = until
        batch = (await self._outbox(day)).batch(self.position, until, LARGEST_BATCH)
        self._taken = batch.until_ms
        clock = {
            "time_ms": batch.until_ms,
            "live_from": self.live_from,
            "history_days": self.history_days,
            "simulation": self.simulation.parameters,
            "incidents": [asdict(incident) for incident in self.simulation.incidents],
            "changes": [asdict(change) for change in self.simulation.changes],
            "scenario": self.scenario,
        }
        await self.publisher.publish(batch.messages, clock)
        was_live, self.position = self.live, batch.until_ms
        if self.live and not was_live:
            self.clock.change(time_ms=self.position)
        self._count(batch)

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
        """What a day has to send. The next day is made in a thread before it begins."""
        for number in (day, day + 1):
            if number not in self._days:
                self._days[number] = asyncio.create_task(
                    asyncio.to_thread(Outbox.of, self.simulation, number, self.settings)
                )
        for number in [number for number in self._days if number < day]:
            del self._days[number]
        return await self._days[day]

    def _count(self, batch: Batch) -> None:
        topic = self.settings.payments_topic
        payments = sum(message.topic == topic for message in batch.messages)
        self.totals.payments += payments
        self.totals.reports += len(batch.messages) - payments
        self.totals.fraud += batch.fraud
        self.totals.transactions += 1
