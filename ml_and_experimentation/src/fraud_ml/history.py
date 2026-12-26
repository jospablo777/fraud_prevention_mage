"""Simulated days as a table: the features of each payment, the truth and the report.

The features come from the same function as in the stream, called payment by payment in time
order. Cards are independent of each other, so the work is split by card.
"""

from __future__ import annotations

import os
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from functools import partial
from itertools import repeat
from multiprocessing import get_context
from typing import Any

import numpy as np
import polars as pl

from data_synthesizer.payments import GENUINE, Payments
from data_synthesizer.reports import Reports
from data_synthesizer.rhythm import day_of, day_start
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import LIVE_DAY, Simulation
from fraud_prevention_pipeline.features import FEATURES, MEMORY_DAYS, observe

# Training starts on the first day, when every card, shop and device is new to the stream. A
# model that never saw such days takes a new device for fraud whenever a stream starts empty.
TRAIN = range(35)
# The training days on which the profiles are full. They say what payments look like later.
USUAL = range(int(MEMORY_DAYS), TRAIN.stop)
VALIDATION = range(TRAIN.stop, 42)
TEST = range(VALIDATION.stop, LIVE_DAY)
# The days that the simulator publishes at once before the live ones.
REPLAY = range(LIVE_DAY - Settings.model_fields["history_days"].default, LIVE_DAY)

SHARDS = 16


@dataclass(frozen=True, slots=True)
class Days:
    """Rows of some days, with the columns that evaluation needs as arrays."""

    rows: pl.DataFrame

    def __len__(self) -> int:
        return len(self.rows)

    def keep(self, rows: np.ndarray) -> Days:
        return Days(self.rows.filter(pl.Series(rows)))

    @property
    def is_fraud(self) -> np.ndarray:
        """The truth, which no bank has."""
        return self.rows["scheme"].to_numpy() != GENUINE

    @property
    def amount(self) -> np.ndarray:
        return self.rows["amount"].to_numpy()

    def reported(self, by_day: int = LIVE_DAY) -> np.ndarray:
        """What the bank knows at the start of a day: payments reported as fraud until then."""
        return (self.rows["reported_ms"] < day_start(by_day)).fill_null(False).to_numpy()

    def summary(self) -> dict[str, int | float]:
        fraud = int(self.is_fraud.sum())
        return {"payments": len(self), "fraud": fraud, "fraud_share": round(fraud / len(self), 6)}


def table(days: int = LIVE_DAY, first: int = 0, **parameters: Any) -> pl.DataFrame:
    """One row per payment in time order, from a stream that starts empty on the day `first`.

    `parameters` are those of `Simulation`. Reports are followed for 45 days more, until the
    last one is in.
    """
    work = partial(_shard, range(first, days), parameters)
    # Before Python 3.14, Linux copies the process with the locks that Polars' threads hold,
    # and the copies wait for them forever. "spawn" starts new processes.
    processes = min(SHARDS, os.cpu_count() or 1)
    with ProcessPoolExecutor(processes, mp_context=get_context("spawn")) as pool:
        parts = pool.map(work, range(SHARDS), repeat(SHARDS))
        rows = pl.concat(list(parts))
    simulation = Simulation(**parameters)
    told = Reports.concat([simulation.reports(day) for day in range(days + 46)])
    reports = pl.DataFrame({"number": told.number, "reported_ms": told.time_ms})
    first = reports.group_by("number").agg(pl.col("reported_ms").min())
    return rows.join(first, on="number", how="left").sort("time_ms", "number")


def pick(rows: pl.DataFrame, days: range) -> Days:
    return Days(rows.filter(pl.col("day").is_between(days.start, days.stop - 1)))


def _shard(days: range, parameters: dict[str, Any], shard: int, shards: int) -> pl.DataFrame:
    """The rows of every sixteenth card."""
    simulation = Simulation(**parameters)
    parts = []
    for day in days:
        payments = simulation.payments(day)
        parts.append(payments[payments.card % shards == shard])
    payments = Payments.concat(parts)
    profiles, rows = {}, []
    for payment in payments.messages(simulation.world):
        card = payment["card_id"]
        features, profiles[card] = observe(profiles.get(card), payment)
        rows.append(tuple(features.values()))
    return pl.DataFrame(
        rows, schema=list(FEATURES), orient="row", infer_schema_length=None
    ).with_columns(
        number=payments.number,
        card=payments.card,
        time_ms=payments.time_ms,
        day=day_of(payments.time_ms),
        scheme=payments.scheme,
        attack=payments.attack,
    )
