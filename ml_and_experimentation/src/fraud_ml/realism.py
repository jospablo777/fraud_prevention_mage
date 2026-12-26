"""Simulated payments next to the real ones, in everything that both have.

The data set shows the time, the amount and the label of a payment and hides the rest. Its
side of the comparison comes from the calibration, so nothing has to be downloaded.
"""

from __future__ import annotations

import json
from typing import Any

import numpy as np

from data_synthesizer.calibration import load
from data_synthesizer.payments import Payments
from data_synthesizer.rhythm import EPOCH_MS
from data_synthesizer.simulation import LIVE_DAY, Simulation
from fraud_ml import paths
from fraud_ml.calibration import bursts
from fraud_ml.files import write_json

HOUR_MS, DAY_HOURS = 3_600_000, 24
BANKS = (1, 2, 3)
LIKE_REAL = 57_000  # cards that make as many payments a day as the data set has
WEEK, TWO_DAYS = range(28, 35), 2  # the data set covers two days
PERCENTILES = range(1, 100)
SIZES = {"1": (1, 1), "2": (2, 2), "3": (3, 3), "4 or 5": (4, 5), "6 to 10": (6, 10)}
COMMON = (1.00, 99.99)  # the amounts that a fraudster in the data set repeats


def compare() -> None:
    write_json(paths.REPORTS / "realism.json", report())


def report() -> dict[str, Any]:
    real = load()
    large = [Simulation(seed=seed, cards=LIKE_REAL) for seed in BANKS]
    weeks = [Payments.concat([bank.payments(day) for day in WEEK]) for bank in large]
    genuine = [week[~week.is_fraud] for week in weeks]
    found = [[day[day.is_fraud] for day in map(bank.payments, range(LIVE_DAY))] for bank in large]
    fraud = Payments.concat([day for days in found for day in days])
    sizes = [np.unique(Payments.concat(days).attack, return_counts=True)[1] for days in found]

    steps = np.concatenate(real.attacks)
    ranks = np.linspace(0, 100, len(real.amounts_cents))
    return {
        "real": {
            "hours": _by_hour(real.rhythm),
            "fraud_hours": _by_hour(real.fraud_rhythm),
            "bursts": json.loads((paths.REPORTS / "calibration.json").read_text())["bursts"],
            "amounts": (np.interp(PERCENTILES, ranks, real.amounts_cents) / 100).tolist(),
            "fraud_amounts": amounts(steps[:, 1]),
            "attack_sizes": attack_sizes(np.array([len(attack) for attack in real.attacks])),
            "repeated_amounts": repeated(steps[:, 1]),
        },
        "simulated": {
            "hours": np.mean([hours(bank.time_ms) for bank in genuine], axis=0).round(4).tolist(),
            "fraud_hours": hours(fraud.time_ms),
            "bursts": [_bursts(bank) for bank in genuine],
            "amounts": amounts(np.concatenate([bank.cents for bank in genuine])),
            "fraud_amounts": amounts(fraud.cents),
            "attack_sizes": attack_sizes(np.concatenate(sizes)),
            "repeated_amounts": repeated(fraud.cents),
        },
    }


def hours(time_ms: np.ndarray) -> list[float]:
    """Payments in each hour of the day over the mean of all hours."""
    counts = np.bincount(time_ms // HOUR_MS % DAY_HOURS, minlength=DAY_HOURS)
    return (counts / counts.mean()).round(4).tolist()


def amounts(cents: np.ndarray) -> list[float]:
    return np.percentile(cents / 100, PERCENTILES).round(2).tolist()


def repeated(cents: np.ndarray) -> dict[str, float]:
    """Share of the payments with exactly one of the amounts in `COMMON`."""
    return {f"{one:.2f}": round(float(np.mean(cents == round(one * 100))), 4) for one in COMMON}


def attack_sizes(sizes: np.ndarray) -> dict[str, float]:
    """Share of the attacks by their number of payments."""
    found = {name: ((sizes >= low) & (sizes <= high)).mean() for name, (low, high) in SIZES.items()}
    found["more"] = 1 - sum(found.values())
    return {name: round(float(share), 4) for name, share in found.items()}


def _by_hour(quarters: np.ndarray) -> list[float]:
    return quarters.reshape(DAY_HOURS, -1).mean(axis=1).round(4).tolist()


def _bursts(genuine: Payments) -> dict[str, Any]:
    """The same measure as for the real payments, on as many days."""
    start = EPOCH_MS + WEEK.start * DAY_HOURS * HOUR_MS
    seconds = (genuine.time_ms - start) / 1000
    return bursts(np.sort(seconds[seconds < TWO_DAYS * DAY_HOURS * 3600]))
