"""The Kafka messages of a day, written when they go out."""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, replace
from operator import attrgetter
from typing import Any, NamedTuple, Self

import numpy as np
import orjson

from data_synthesizer.chance import Purpose, draws
from data_synthesizer.payments import Payments
from data_synthesizer.reports import Reports
from data_synthesizer.rhythm import day_of, day_start
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import MALFORMED, MINUTE_MS, Incident, Simulation
from data_synthesizer.world import World

# What producers get wrong. Each function turns a payment into bytes a consumer must refuse.
DAMAGES: tuple[Callable[[dict[str, Any]], bytes], ...] = (
    lambda payment: orjson.dumps(payment)[:120],
    lambda payment: orjson.dumps(payment | {"amount": -payment["amount"] - 1}),
    lambda payment: orjson.dumps(payment | {"amount": f"{payment['amount']} EUR"}),
    lambda payment: orjson.dumps(payment | {"event_time": "yesterday"}),
    lambda payment: orjson.dumps(payment | {"latitude": 123.4}),
    lambda payment: orjson.dumps(payment | {"category": "casino"}),
    lambda payment: orjson.dumps({k: v for k, v in payment.items() if k != "merchant_id"}),
)


class Message(NamedTuple):
    time_ms: int
    topic: str
    key: bytes  # the card, so that a card stays in one partition
    value: bytes


class Batch(NamedTuple):
    """Messages that go out together, in time order."""

    messages: list[Message]
    until_ms: int  # they are complete up to this time
    fraud: int  # payments among them


@dataclass(frozen=True, slots=True)
class Outbox:
    """A day as numbers, which need a quarter of the memory of its messages."""

    payments: Payments
    reports: Reports
    malformed: list[Message]
    times: np.ndarray  # of all three, in order
    world: World
    settings: Settings

    def __len__(self) -> int:
        return len(self.times)

    @classmethod
    def of(cls, simulation: Simulation, day: int, settings: Settings) -> Self:
        payments, reports = simulation.payments(day), simulation.reports(day)
        malformed = [
            Message(time, settings.payments_topic, key, value)
            for number, incident in enumerate(simulation.incidents)
            if incident.kind == MALFORMED and day_of(incident.start_ms) == day
            for time, key, value in _malformed(simulation, number, incident)
        ]
        malformed.sort(key=attrgetter("time_ms"))
        broken = np.array([message.time_ms for message in malformed], dtype=np.int64)
        return cls(
            payments,
            reports,
            malformed,
            np.sort(np.concatenate([payments.time_ms, reports.time_ms, broken])),
            simulation.world,
            settings,
        )

    def batch(self, after_ms: int, until_ms: int, limit: int) -> Batch:
        """The messages of a period.

        `limit` may end the period early. Messages of one millisecond are never separated.
        """
        rows = _between(self.times, after_ms, until_ms)
        if rows.stop - rows.start > limit:
            until_ms = int(self.times[rows.start + limit - 1])
        payments = self.payments[_between(self.payments.time_ms, after_ms, until_ms)]
        reports = self.reports[_between(self.reports.time_ms, after_ms, until_ms)]
        first, last = (
            bisect_right(self.malformed, time, key=attrgetter("time_ms"))
            for time in (after_ms, until_ms)
        )
        topics = self.settings.payments_topic, self.settings.reports_topic
        messages = [
            *_written(payments.time_ms, topics[0], payments.messages(self.world)),
            *_written(reports.time_ms, topics[1], reports.messages()),
            *self.malformed[first:last],
        ]
        messages.sort(key=attrgetter("time_ms"))
        return Batch(messages, until_ms, int(payments.is_fraud.sum()))


def _between(times: np.ndarray, after_ms: int, until_ms: int) -> slice:
    return slice(*np.searchsorted(times, (after_ms, until_ms), side="right").tolist())


def _written(
    times: np.ndarray, topic: str, contents: Iterable[dict[str, Any]]
) -> Iterator[Message]:
    for time, content in zip(times.tolist(), contents, strict=True):
        yield Message(time, topic, content["card_id"].encode(), compact(content))


def compact(content: dict[str, Any]) -> bytes:
    """The content as JSON, copied out of the buffer of 4 kB in which orjson leaves it.

    Without the copy, a batch of 5,000 messages takes 20 MB instead of 2.
    """
    return bytes(memoryview(orjson.dumps(content)))


def _malformed(
    simulation: Simulation, number: int, incident: Incident
) -> Iterator[tuple[int, bytes, bytes]]:
    """Time, key and value of each damaged payment."""
    rng = draws(simulation.seed, Purpose.INCIDENTS, number, incident.start_ms)
    day = day_of(incident.start_ms)
    payments = simulation.payments(day)
    window = min(incident.minutes * MINUTE_MS, day_start(day + 1) - incident.start_ms)
    times = np.sort(incident.start_ms + rng.integers(1, window, size=incident.attacks))
    sample = payments[rng.choice(len(payments), size=incident.attacks)]
    sample = replace(sample, time_ms=times)
    kinds = rng.integers(len(DAMAGES), size=len(sample)).tolist()
    contents = zip(times.tolist(), kinds, sample.messages(simulation.world), strict=True)
    for index, (time, kind, content) in enumerate(contents):
        content["payment_id"] = f"malformed-{number}-{index}"
        yield time, content["card_id"].encode(), DAMAGES[kind](content)
