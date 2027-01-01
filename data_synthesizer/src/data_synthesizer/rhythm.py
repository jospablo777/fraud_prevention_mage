"""When people pay: ranks of the day turned into times that follow the measured rhythm."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import accumulate

import numpy as np

from data_synthesizer.calibration import Calibration
from data_synthesizer.chance import Purpose, draws

DAY_MS = 86_400_000

# A simulated day starts at 04:00, the quietest hour. Cardholders change city between days,
# so few of them pay in two cities within minutes.
START_HOUR = 4
EPOCH_MS = int(datetime(2026, 1, 5, START_HOUR, tzinfo=UTC).timestamp()) * 1000

STEP_SECONDS = 10
STEPS = 86_400 // STEP_SECONDS


def day_start(day: int) -> int:
    """First millisecond of a simulated day, in Unix time."""
    return EPOCH_MS + day * DAY_MS


def day_of(time_ms: int) -> int:
    return (time_ms - EPOCH_MS) // DAY_MS


@dataclass(frozen=True, slots=True)
class Rhythm:
    """Turns ranks in [0, 1) into times. Even ranks give payments at the measured pace."""

    rates: np.ndarray  # payments per step from 04:00, over their mean

    @classmethod
    def from_quarters(cls, quarters: np.ndarray) -> Rhythm:
        middle = (np.arange(96) + 0.5) * 900
        seconds = (np.arange(STEPS) + 0.5) * STEP_SECONDS + START_HOUR * 3600
        return cls(np.interp(seconds, middle, quarters, period=86_400))

    def with_bursts(self, seed: int, day: int, deviation: float, memory: float) -> Rhythm:
        """The rate of one day, with an Ornstein-Uhlenbeck process on top.

        Uhlenbeck and Ornstein (1930), On the Theory of the Brownian Motion,
        https://doi.org/10.1103/PhysRev.36.823
        """
        keep = np.exp(-STEP_SECONDS / memory)
        noise = draws(seed, Purpose.BURSTS, day).standard_normal(STEPS) * deviation
        noise[1:] *= np.sqrt(1 - keep**2)
        wandering = np.fromiter(accumulate(noise, lambda x, e: keep * x + e), float, STEPS)
        return Rhythm(self.rates * np.maximum(0.0, 1 + wandering))

    def without(self, other: Rhythm, share: float) -> Rhythm:
        """The rhythm of the rest, when `share` of the payments follow another one.

        Both parts together have this rhythm, unless the other one takes more than there is.
        """
        ours, theirs = (one.rates / one.rates.mean() for one in (self, other))
        return Rhythm(np.maximum(ours - share * theirs, 0.0))

    def times(self, day: int, rank: np.ndarray) -> np.ndarray:
        """Unix times in milliseconds."""
        passed = np.concatenate([[0.0], np.cumsum(self.rates)])
        position = np.interp(rank, passed / passed[-1], np.arange(STEPS + 1))
        return day_start(day) + (position * STEP_SECONDS * 1000).astype(np.int64)


def genuine_rhythm(calibration: Calibration) -> Rhythm:
    return Rhythm.from_quarters(calibration.rhythm)


def fraud_rhythm(calibration: Calibration) -> Rhythm:
    return Rhythm.from_quarters(calibration.fraud_rhythm)
