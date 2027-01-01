"""Groups of reported fraud, and the group that a payment resembles the most.

A payment becomes a point: in each direction, how far one of its details lies from that of an
average payment. Thefts of the same kind lie close to each other. `group_frauds` finds the
groups with k-means, and this module places other payments among them.

Sources:
  Lloyd (1982), Least Squares Quantization in PCM, the method k-means,
      https://doi.org/10.1109/TIT.1982.1056489
  scikit-learn, KMeans,
      https://scikit-learn.org/stable/modules/generated/sklearn.cluster.KMeans.html
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np

from fraud_prevention_pipeline.features import CHANNELS, FEATURES
from fraud_prevention_pipeline.usual import NUMBERS, inputs

FURTHEST = 3.0  # standard deviations. An extreme value shall not hide all other details.
OF_A_CHANNEL = 2.0  # Two payments through different channels are 2.8 standard deviations apart.
PLACES = [FEATURES.index(name) for name in NUMBERS]


def numbers(payments: Mapping[str, Sequence[Any]]) -> np.ndarray:
    """The details that are numbers, on the scales that the isolation forest uses."""
    return inputs(payments, {"channel": {}, "category": {}})[:, PLACES]


def points(
    payments: Mapping[str, Sequence[Any]], mean: np.ndarray, deviation: np.ndarray
) -> np.ndarray:
    """A row per payment, with the details in standard deviations and a column per channel."""
    far = np.clip((numbers(payments) - mean) / deviation, -FURTHEST, FURTHEST)
    channel = np.array(payments["channel"])
    return np.column_stack([far, *(OF_A_CHANNEL * (channel == name) for name in CHANNELS)])


def nearest(place: np.ndarray, centers: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """The closest center of each point, and the distance to it."""
    distances = np.sqrt(((place[:, None, :] - centers[None, :, :]) ** 2).sum(axis=2))
    found = distances.argmin(axis=1)
    return found, distances[np.arange(len(place)), found]


def match(
    payments: Mapping[str, Sequence[Any]], patterns: Mapping[str, Any]
) -> tuple[np.ndarray, np.ndarray]:
    """The pattern that each payment resembles the most, and if it lies within its reach.

    `patterns` are the facts that `group_frauds` has written.
    """
    groups = patterns["groups"]
    centers = np.array([one["center"] for one in groups])
    place = points(payments, np.array(patterns["mean"]), np.array(patterns["deviation"]))
    found, distance = nearest(place, centers)
    reach = np.array([one["reach"] for one in groups])
    return np.array([one["number"] for one in groups])[found], distance <= reach[found]
