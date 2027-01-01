"""What the simulator takes from real payments.

The data set hides its columns behind principal components, but the time, the amount and the
label are as recorded. They give the daily rhythm, the size and length of bursts, the
distribution of amounts, the hours of fraud, and the pace and the amounts of each attack.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import numpy as np
from scipy.ndimage import gaussian_filter1d
from scipy.optimize import curve_fit

from fraud_ml import files, paths
from fraud_ml.ulb import SHA256, RealPayments, load

DAY = 86_400
WINDOWS = np.array([1, 2, 5, 10, 20, 30, 60, 120, 300, 600])
LINK_SECONDS = 1800
SHUFFLES = 20


def rhythm(seconds: np.ndarray, bandwidth_minutes: float) -> np.ndarray:
    """Payments per quarter hour of the day over their mean, smoothed around the clock."""
    minutes = np.bincount((seconds % DAY // 60).astype(int), minlength=1440).astype(float)
    smooth = gaussian_filter1d(minutes, bandwidth_minutes, mode="wrap")
    quarters = smooth.reshape(96, 15).mean(axis=1)
    return quarters / quarters.mean()


def relative_variance(seconds: np.ndarray, trend_seconds: float = 900) -> np.ndarray:
    """Variance of the payment rate in windows of each length, without the Poisson part.

    For counts with mean `m`, a Poisson process has a variance of `m`. What exceeds it,
    divided by `m` squared, is the variance of the rate itself.
    """
    counts = np.bincount(seconds.astype(int)).astype(float)
    trend = gaussian_filter1d(counts, trend_seconds, mode="reflect")
    found = []
    for window in WINDOWS:
        whole = len(counts) // window * window
        count = counts[:whole].reshape(-1, window).sum(axis=1)
        mean = trend[:whole].reshape(-1, window).sum(axis=1)
        found.append((((count - mean) ** 2).sum() - mean.sum()) / (mean**2).sum())
    return np.array(found)


def wandering_rate(window: np.ndarray, variance: float, memory: float) -> np.ndarray:
    """Relative variance of an Ornstein-Uhlenbeck rate averaged over a window.

    Uhlenbeck and Ornstein (1930), On the Theory of the Brownian Motion,
    https://doi.org/10.1103/PhysRev.36.823
    """
    ratio = memory / window
    return variance * 2 * ratio * (1 - ratio * (1 - np.exp(-1 / ratio)))


def bursts(seconds: np.ndarray) -> dict[str, Any]:
    """How far the payment rate wanders from its trend, and for how long."""
    measured = relative_variance(seconds)
    (variance, memory), _ = curve_fit(wandering_rate, WINDOWS, measured, p0=(0.05, 40))
    return {
        "deviation": round(float(np.sqrt(variance)), 3),
        "memory_seconds": round(float(memory), 1),
        "windows": WINDOWS.tolist(),
        "measured": measured.round(5).tolist(),
        "fitted": wandering_rate(WINDOWS, variance, memory).round(5).tolist(),
    }


def link(seconds: np.ndarray, alike: np.ndarray) -> np.ndarray:
    """Group number of each fraud: alike payments at most `LINK_SECONDS` apart share one."""
    near = alike & (np.abs(seconds[:, None] - seconds[None]) <= LINK_SECONDS)
    group = np.arange(len(seconds))
    for row in range(len(seconds)):
        linked = group[near[row]]
        group[np.isin(group, linked)] = linked.min()
    return group


def attacks(payments: RealPayments) -> tuple[list[list[tuple[float, int]]], dict[str, Any]]:
    """Frauds that look like steps of one attack, each as its gaps and its amounts in cents.

    Two frauds are alike when their features are closer than those of 99% of random pairs.
    `by_chance` repeats the count with the times shuffled, which shows how many links
    similarity alone would give.
    """
    seconds, rows = payments.seconds[payments.is_fraud], payments.features[payments.is_fraud]
    cents = np.round(rows[:, -1] * 100).astype(int)
    rows[:, -1] = np.log1p(rows[:, -1])
    rows = (rows - rows.mean(axis=0)) / rows.std(axis=0)
    distance = np.sqrt(((rows[:, None] - rows[None]) ** 2).mean(axis=2))
    alike = distance < np.percentile(distance[np.triu_indices(len(rows), 1)], 1)

    group = link(seconds, alike)
    shapes = []
    for number in np.unique(group):
        steps = group == number
        gaps = np.diff(seconds[steps], prepend=seconds[steps][0])
        shapes.append(list(zip(gaps.round(1).tolist(), cents[steps].tolist(), strict=True)))

    rng = np.random.default_rng(0)
    orders = [rng.permutation(len(seconds)) for _ in range(SHUFFLES)]
    chance = [np.unique(link(seconds, alike[np.ix_(o, o)])).size for o in orders]
    sizes = np.bincount([len(shape) for shape in shapes])
    evidence = {
        "frauds": len(seconds),
        "attacks": len(shapes),
        "attacks_by_chance": round(float(np.mean(chance)), 1),
        "sizes": {str(size): int(n) for size, n in enumerate(sizes) if n},
    }
    return shapes, evidence


def calibrate(payments: RealPayments) -> tuple[dict[str, Any], dict[str, Any]]:
    """The simulator's parameters, and the evidence behind them for the documentation."""
    genuine, fraud = payments.seconds[~payments.is_fraud], payments.seconds[payments.is_fraud]
    burst = bursts(genuine)
    shapes, sequences = attacks(payments)
    source = {"sha256": SHA256, **payments.summary()}
    ranks = np.linspace(0, 1, 10_001)
    amounts = np.quantile(payments.amount[~payments.is_fraud], ranks, method="nearest")
    parameters = {
        "source": source,
        "fraud_share": round(float(payments.is_fraud.mean()), 6),
        "rhythm": rhythm(genuine, 20).round(4).tolist(),
        "fraud_rhythm": rhythm(fraud, 60).round(4).tolist(),
        "burst_deviation": burst["deviation"],
        "burst_memory_seconds": burst["memory_seconds"],
        "amounts_cents": np.round(amounts * 100).astype(int).tolist(),
        "attacks": shapes,
    }
    return parameters, {"source": source, "bursts": burst, "attacks": sequences}


def write(data: Path) -> None:
    parameters, evidence = calibrate(load(data))
    lines = [f"  {json.dumps(name)}: {json.dumps(value)}" for name, value in parameters.items()]
    files.write(paths.CALIBRATION, "{\n" + ",\n".join(lines) + "\n}\n")
    files.write_json(paths.REPORTS / "calibration.json", evidence)
