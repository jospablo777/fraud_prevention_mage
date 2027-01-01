"""Writes a fitted explainable boosting machine as the scorecard that the stream reads."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

import numpy as np
import polars as pl
from interpret.glassbox import ExplainableBoostingClassifier

from fraud_ml.recipes import columns
from fraud_prevention_pipeline.scorecard import Scorecard

DIGITS = 4


def card(model: ExplainableBoostingClassifier, usual: pl.DataFrame, **facts: Any) -> dict[str, Any]:
    """The scorecard. `facts` say what it is, how it was trained and how well it does.

    `usual` are payments as the stream will see them. Each table gets its `importance`, the
    mean distance of their points from zero, and the tables of one feature get `shares`, the
    part of the payments in each place. The dashboard measures drift against those.
    """
    content = {
        **facts,
        "base": round(float(model.intercept_[0]), DIGITS),
        "features": list(model.feature_names_in_),
        "terms": terms(model),
    }
    scorecard, values = Scorecard(content), columns(usual)
    importance = np.abs(scorecard.points(values)).mean(axis=0)
    for number, term in enumerate(scorecard.terms):
        written = content["terms"][number]
        written["importance"] = round(float(importance[number]), 5)
        if len(term.axes) == 1:
            [axis] = term.axes
            places = np.bincount(axis.places(values[axis.feature]), minlength=len(axis))
            written["axes"][0]["shares"] = (places / len(usual)).round(6).tolist()
    return content


def terms(model: ExplainableBoostingClassifier) -> list[dict[str, Any]]:
    """The tables of points."""
    found = []
    for features, scores in zip(model.term_features_, model.term_scores_, strict=True):
        points = np.round(np.asarray(scores), DIGITS)
        axes = [_axis(model, feature, len(features)) for feature in features]
        if "cuts" in axes[0] and len(axes) == 1:
            axes[0]["cuts"], points = _merge(axes[0]["cuts"], points)
        found.append({"importance": 0.0, "axes": axes, "points": points.tolist()})
    return found


def versions(model: ExplainableBoostingClassifier, version: str) -> dict[str, np.ndarray]:
    """The models behind the scorecard, one per sample of the training payments.

    Points are kept in thousandths as small whole numbers, which takes 160 kB for all eight.
    The mean of the versions is the scorecard, up to that rounding.
    """
    arrays = {"version": np.array(version), "base": np.ravel(model.bagged_intercept_)}
    for number, (features, scores) in enumerate(
        zip(model.term_features_, model.bagged_scores_, strict=True)
    ):
        axis = _axis(model, features[0], len(features))
        if "cuts" in axis and len(features) == 1:
            arrays[f"cuts_{number}"] = np.array(axis["cuts"])
        arrays[f"thousandths_{number}"] = np.round(1000 * np.asarray(scores)).astype(np.int16)
    return arrays


def _axis(model: ExplainableBoostingClassifier, feature: int, size: int) -> dict[str, Any]:
    """The names or cuts of a feature. Pairs use coarser ranges than single features.

    Many cuts are the next number after a common value, such as 2.9800000000000004. They stay
    as they are: rounded to 2.98, the cut would send that amount to the other side.
    """
    levels = model.bins_[feature]
    bins = levels[min(len(levels), size) - 1]
    name = model.feature_names_in_[feature]
    if isinstance(bins, Mapping):
        return {"feature": name, "names": sorted(bins, key=bins.__getitem__)}
    return {"feature": name, "cuts": np.asarray(bins).tolist()}


def _merge(cuts: list[float], points: np.ndarray) -> tuple[list[float], np.ndarray]:
    """Join neighbouring ranges with the same points. Training left many of them."""
    ranges = points[1:-1]
    starts = np.r_[0, 1 + np.flatnonzero(np.diff(ranges))]
    return (
        np.array(cuts)[starts[1:] - 1].tolist(),
        np.r_[points[0], ranges[starts], points[-1]],
    )


def dumps(content: Mapping[str, Any]) -> str:
    """JSON with one line per fact and per term, so that Git shows what a training changed."""
    lines = []
    for name, value in content.items():
        if name == "terms":
            body = ",\n".join(f"    {json.dumps(term)}" for term in value)
            lines.append(f'  "terms": [\n{body}\n  ]')
        else:
            lines.append(f"  {json.dumps(name)}: {json.dumps(value)}")
    return "{\n" + ",\n".join(lines) + "\n}\n"
