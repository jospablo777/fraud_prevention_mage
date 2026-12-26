"""The Kafka messages of a day, ready to send."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any, Self

import numpy as np
import orjson

from data_synthesizer.chance import Purpose, draws
from data_synthesizer.rhythm import day_of, day_start
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import MALFORMED, MINUTE_MS, Incident, Simulation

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


@dataclass(frozen=True, slots=True)
class Outbox:
    """Messages in time order. Each has the card as its key, so a card stays in one partition."""

    times: np.ndarray
    topics: list[str]
    keys: list[bytes]
    values: list[bytes]
    is_fraud: np.ndarray

    def __len__(self) -> int:
        return len(self.values)

    @classmethod
    def of(cls, simulation: Simulation, day: int, settings: Settings) -> Self:
        payments, reports = simulation.payments(day), simulation.reports(day)
        messages = [
            (settings.payments_topic, message["card_id"].encode(), compact(message))
            for message in payments.messages(simulation.world)
        ]
        messages += [
            (settings.reports_topic, message["card_id"].encode(), compact(message))
            for message in reports.messages()
        ]
        times = [payments.time_ms, reports.time_ms]
        for number, incident in enumerate(simulation.incidents):
            if incident.kind == MALFORMED and day_of(incident.start_ms) == day:
                bad_times, bad = _malformed(simulation, number, incident)
                times.append(bad_times)
                messages += [(settings.payments_topic, key, value) for key, value in bad]
        when = np.concatenate(times)
        order = np.argsort(when, kind="stable")
        topics, keys, values = zip(*(messages[row] for row in order.tolist()), strict=True)
        fraud = np.concatenate([payments.is_fraud, np.zeros(len(when) - len(payments), bool)])
        return cls(when[order], list(topics), list(keys), list(values), fraud[order])

    def between(self, after_ms: int, until_ms: int, limit: int) -> tuple[slice, int]:
        """The messages of a period, and the time up to which they are complete.

        `limit` may end the period early. Messages of one millisecond are never separated.
        """
        first, last = np.searchsorted(self.times, (after_ms, until_ms), side="right").tolist()
        if last - first <= limit:
            return slice(first, last), until_ms
        reached = int(self.times[first + limit - 1])
        return slice(first, int(np.searchsorted(self.times, reached, side="right"))), reached


def compact(message: dict[str, Any]) -> bytes:
    """The message as JSON, copied out of the buffer of 4 kB in which orjson leaves it.

    A day has 46,000 messages of 300 bytes. Without the copy they take 190 MB.
    """
    return bytes(memoryview(orjson.dumps(message)))


def _malformed(
    simulation: Simulation, number: int, incident: Incident
) -> tuple[np.ndarray, list[tuple[bytes, bytes]]]:
    rng = draws(simulation.seed, Purpose.INCIDENTS, number, incident.start_ms)
    day = day_of(incident.start_ms)
    payments = simulation.payments(day)
    window = min(incident.minutes * MINUTE_MS, day_start(day + 1) - incident.start_ms)
    times = np.sort(incident.start_ms + rng.integers(1, window, size=incident.attacks))
    sample = payments[rng.choice(len(payments), size=incident.attacks)]
    sample = replace(sample, time_ms=times)
    kinds = rng.integers(len(DAMAGES), size=len(sample)).tolist()
    messages = []
    for index, message in enumerate(sample.messages(simulation.world)):
        message["payment_id"] = f"malformed-{number}-{index}"
        messages.append((message["card_id"].encode(), DAMAGES[kinds[index]](message)))
    return times, messages
