"""When somebody tells the bank that a payment was fraud.

A label arrives hours or days after the payment, and some never arrive. Dal Pozzolo et al. (2018)
call this verification latency, https://doi.org/10.1109/TNNLS.2017.2736643. The shares and the
delays are assumptions, because the data set has labels without their time.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, fields
from typing import Any, Self

import numpy as np

from data_synthesizer.changes import CALM, Levels
from data_synthesizer.payments import Payments, card_id, timestamps

HOUR_MS, DAY_MS = 3_600_000, 86_400_000

# Some cardholders read every notification. The others find the payment on a statement.
QUICK = 0.7
QUICK_MEDIAN_MS, QUICK_SPREAD = 3 * HOUR_MS, 1.0
SLOW_MEDIAN_MS, SLOW_SPREAD = 6 * DAY_MS, 0.8
LONGEST_DAYS = 45

NEVER, NEVER_IF_TINY = 0.1, 0.3
TINY_CENTS = 200
MISTAKES = 1 / 20_000  # share of genuine payments that a cardholder does not recognize

# Changes at full strength: the days that a report waits for somebody to record it (half as
# long up to one and a half times as long), and the share of the reports that get lost.
BACKLOG_DAYS, LOST = 10, 0.7


@dataclass(frozen=True, slots=True)
class Reports:
    time_ms: np.ndarray
    number: np.ndarray  # of the payment
    card: np.ndarray
    cents: np.ndarray

    def __len__(self) -> int:
        return len(self.number)

    def __getitem__(self, rows: slice | np.ndarray) -> Self:
        return type(self)(*(getattr(self, column.name)[rows] for column in fields(self)))

    @classmethod
    def concat(cls, parts: list[Self]) -> Self:
        names = [column.name for column in fields(cls)]
        return cls(*(np.concatenate([getattr(part, name) for part in parts]) for name in names))

    def in_order(self) -> Self:
        return self[np.lexsort((self.number, self.time_ms))]

    def messages(self) -> Iterator[dict[str, Any]]:
        """One dictionary per report, as `contracts/fraud-report.schema.json` describes."""
        for number, card, cents, time in zip(
            self.number.tolist(),
            self.card.tolist(),
            self.cents.tolist(),
            timestamps(self.time_ms),
            strict=True,
        ):
            yield {
                "payment_id": f"{number:016x}",
                "card_id": card_id(card),
                "amount": cents / 100,
                "reported_at": time,
            }


def of_fraud(payments: Payments, rng: np.random.Generator, levels: Levels = CALM) -> Reports:
    """The cardholder reports all payments of an attack in one call, after the last one."""
    _, attack = np.unique(payments.attack, return_inverse=True)
    count = int(attack.max(initial=-1)) + 1
    last = np.zeros(count, dtype=np.int64)
    largest = np.zeros(count, dtype=np.int64)
    np.maximum.at(last, attack, payments.time_ms)
    np.maximum.at(largest, attack, payments.cents)
    never = np.where(largest <= TINY_CENTS, NEVER_IF_TINY, NEVER)
    told = rng.random(count) >= never + (1 - never) * LOST * levels.lost_reports
    delays = _delays(rng, count)
    waits = BACKLOG_DAYS * DAY_MS * levels.slow_reports * (0.5 + rng.random(count))
    delays = np.minimum(delays + waits, LONGEST_DAYS * DAY_MS)
    return _reports(payments, told[attack], last[attack], delays[attack])


def by_mistake(payments: Payments, rng: np.random.Generator) -> Reports:
    """Genuine payments reported as fraud."""
    told = rng.random(len(payments)) < MISTAKES
    delays = QUICK_MEDIAN_MS * rng.lognormal(0, QUICK_SPREAD, len(payments))
    return _reports(payments, told, payments.time_ms, np.minimum(delays, DAY_MS))


def _delays(rng: np.random.Generator, count: int) -> np.ndarray:
    quick = QUICK_MEDIAN_MS * rng.lognormal(0, QUICK_SPREAD, count)
    slow = SLOW_MEDIAN_MS * rng.lognormal(0, SLOW_SPREAD, count)
    return np.minimum(np.where(rng.random(count) < QUICK, quick, slow), LONGEST_DAYS * DAY_MS)


def _reports(payments: Payments, told: np.ndarray, since: np.ndarray, delay: np.ndarray) -> Reports:
    time = since + delay.astype(np.int64)
    return Reports(time[told], payments.number[told], payments.card[told], payments.cents[told])
