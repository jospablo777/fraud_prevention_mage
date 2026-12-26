"""Turns the tables of the scorecard into rows for the charts."""

from __future__ import annotations

import itertools
import json
from functools import cache
from typing import Any

import numpy as np
import pyarrow as pa

from fraud_prevention_pipeline.explanations import NAMES, plain
from fraud_prevention_pipeline.scorecard import PATH, Axis, current

# Drawn on a scale that stretches small values. The others are days up to 14, or shares.
WIDE = (
    "amount",
    "times_usual_amount",
    "spent_24h",
    "payments_1h",
    "payments_24h",
    "small_payments_1h",
    "same_amount_1h",
    "minutes_since_last",
    "travel_kmh",
)
BINS = 48


@cache
def content() -> dict[str, Any]:
    """The file as `fraud_ml` wrote it, with the facts that the stream has no use for."""
    return json.loads(PATH.read_text())


def importance() -> list[dict[str, Any]]:
    rows = [
        {"name": name_of(_features(term)), "points": term["importance"]}
        for term in content()["terms"]
    ]
    return sorted(rows, key=lambda row: -row["points"])


def name_of(features: tuple[str, ...]) -> str:
    """The name of a table: "Travel speed and days with the device"."""
    first, *others = (NAMES[feature] for feature in features)
    return " and ".join([first, *(other[0].lower() + other[1:] for other in others)])


def single(feature: str) -> dict[str, Any]:
    """The table of one feature."""
    return next(term for term in content()["terms"] if _features(term) == (feature,))


def shares_of(feature: str) -> list[float]:
    """The share of the training payments in each row of the feature's table."""
    return single(feature)["axes"][0]["shares"]


def pairs() -> dict[tuple[str, ...], dict[str, Any]]:
    """The tables of two features, by their names."""
    return {_features(term): term for term in content()["terms"] if len(term["axes"]) == 2}


def steps(feature: str) -> tuple[list[dict[str, float]], list[dict[str, float]]]:
    """The curve of a number: where each step begins, and how the payments spread under it."""
    term = single(feature)
    cuts = np.array(term["axes"][0]["cuts"])
    last = cuts[-1] * 1.4 if feature in WIDE else max(cuts[-1] * 1.02, cuts[-1])
    edges = np.concatenate([[min(0.0, cuts[0])], cuts, [last]])
    points = np.array(term["points"][1:-1])
    curve = [
        {"value": float(value), "points": float(point)}
        for value, point in zip(edges, np.append(points, points[-1]), strict=True)
    ]
    stretch, back = (np.log1p, np.expm1) if feature in WIDE else (np.asarray, np.asarray)
    below = np.concatenate([[0.0], np.cumsum(shares_of(feature)[1:-1])])
    grid = np.linspace(stretch(edges[0]), stretch(edges[-1]), BINS + 1)
    share = np.diff(np.interp(grid, stretch(edges), below))
    ends = back(grid)
    spread = [
        {"start": float(low), "end": float(high), "share": float(part)}
        for low, high, part in zip(ends[:-1], ends[1:], share, strict=True)
    ]
    return curve, spread


def named(feature: str) -> list[dict[str, Any]]:
    """The points of each name, the highest first."""
    term = single(feature)
    names = [plain(name) for name in term["axes"][0]["names"]]
    rows = zip(names, term["points"][1:-1], shares_of(feature)[1:-1], strict=True)
    found = [{"name": name, "points": point, "share": share} for name, point, share in rows]
    return sorted(found, key=lambda row: -row["points"])


def grid(term: dict[str, Any]) -> list[dict[str, Any]]:
    """Every cell of a table of two features. "none" stays out where every payment has a value."""
    first, second = (_places(axis) for axis in term["axes"])
    skip = [int(not shares_of(axis["feature"])[0]) for axis in term["axes"]]
    return [
        {"first": first[row], "second": second[column], "points": term["points"][row][column]}
        for row in range(skip[0], len(first))
        for column in range(skip[1], len(second))
    ]


def drift(recent: pa.Table) -> list[dict[str, Any]]:
    """The population stability index of each feature, the largest first.

    It compares the share of the payments in each range of the feature's own table with the
    share there in training: sum((now - then) * ln(now / then)).
    """
    if not recent.num_rows:
        return []
    rows, floor = [], 0.5 / recent.num_rows
    for term in current().terms:
        if len(term.axes) > 1:
            continue
        axis: Axis = term.axes[0]
        places = axis.places(recent[axis.feature].to_pylist())
        now = np.bincount(places, minlength=len(axis)) / len(places)
        then = np.array(shares_of(axis.feature))
        now, then = np.maximum(now, floor), np.maximum(then, floor)
        rows.append(
            {"name": NAMES[axis.feature], "index": float(((now - then) * np.log(now / then)).sum())}
        )
    return sorted(rows, key=lambda row: -row["index"])


def _features(term: dict[str, Any]) -> tuple[str, ...]:
    return tuple(axis["feature"] for axis in term["axes"])


def _places(axis: dict[str, Any]) -> list[str]:
    if "names" in axis:
        return ["none", *(plain(name) for name in axis["names"])]
    cuts = [f"{cut:,.4g}" for cut in axis["cuts"]]
    between = [f"{low} to {high}" for low, high in itertools.pairwise(cuts)]
    return ["none", f"below {cuts[0]}", *between, f"from {cuts[-1]}"]
