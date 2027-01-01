"""What a probability of fraud means to the people who read it.

The scorecard adds points on the scale of log-odds, where a step from 0.1% to 1% is as long as
one from 50% to 91%. People think in percentages. So a probability gets one of three levels here,
with the colors of a traffic light, and its distance from the probability of an average payment
is divided among the features in percentage points.

Sources:
  Shapley (1952), A Value for N-Person Games, https://doi.org/10.7249/P0295
  Molnar, Interpretable Machine Learning, chapter on Shapley values,
      https://christophm.github.io/interpretable-ml-book/shapley.html
  Lundberg and Lee (2017), A Unified Approach to Interpreting Model Predictions,
      https://arxiv.org/abs/1705.07874
  SHAP, `TreeExplainer(model_output="probability")`, whose values also sum to the probability:
      https://shap.readthedocs.io/en/latest/generated/shap.TreeExplainer.html
  Stripe Radar, three levels of risk in front of a score:
      https://docs.stripe.com/radar/risk-evaluation
  Wilson (1927), Probable Inference, the Law of Succession, and Statistical Inference, the range
      of a share, https://doi.org/10.1080/01621459.1927.10502953
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from math import factorial, sqrt

import numpy as np


@dataclass(frozen=True, slots=True)
class Level:
    name: str
    start: float
    """The lowest probability of the level."""


# From 50% on, fraud is more likely than not. Below 5% are 998 of 1,000 payments.
LEVELS = (Level("low", 0.0), Level("medium", 0.05), Level("high", 0.5))


def level(probability: float) -> Level:
    """The level of a probability as the pages write it. Those of 49.98% read 50.0%."""
    written = round(probability, 3)
    return next(one for one in reversed(LEVELS) if written >= one.start)


def level_numbers(probability: np.ndarray) -> np.ndarray:
    """The place in `LEVELS` of many probabilities, as `level` finds it for one."""
    return np.digitize(np.round(probability, 3), [one.start for one in LEVELS[1:]])


def likely_share(count: int, total: int) -> tuple[float, float]:
    """The shares that fit `count` of `total`, with a confidence of 95%.

    Wilson's interval. For few cases it stays between 0 and 1, and it is never empty.
    """
    if not total:
        return 0.0, 1.0
    z, share = 1.959964, count / total
    middle = share + z**2 / (2 * total)
    half = z * sqrt(share * (1 - share) / total + z**2 / (4 * total**2))
    scale = 1 + z**2 / total
    return max(0.0, (middle - half) / scale), min(1.0, (middle + half) / scale)


def chance(log_odds: float | np.ndarray) -> float | np.ndarray:
    """Log-odds as a probability in percent."""
    return 100 / (1 + np.exp(-log_odds))


def percentage_points(base: float, points: Mapping[str, float]) -> dict[str, float]:
    """What each feature adds to the probability of a payment, or takes from it.

    The same points move a probability of 50% by more than one of 1%, so the effect of a feature
    depends on those that came before it. Its Shapley value is the mean over all orders. The
    values sum to the difference between this payment and an average one.

    A scorecard needs no sample of them. The probability for a set of features follows from the
    sum of their points, so all 131,072 sets of 17 features take 3 ms.
    """
    sums = np.array([base], dtype=np.float64)
    for value in points.values():
        sums = np.concatenate([sums, sums + value])
    return dict(zip(points, shapley_values(chance(sums)), strict=True))


def shapley_values(worth: np.ndarray) -> list[float]:
    """The mean step that each of some players adds, over all orders in which they can come.

    `worth` has a value for each set of players. Bit `place` of its index says if the set has
    the player at that place.
    """
    count, sizes = len(worth).bit_length() - 1, np.zeros(1, dtype=np.intp)
    for _ in range(count):
        sizes = np.concatenate([sizes, sizes + 1])
    # The share of all orders in which exactly `size` players come before this one.
    shares = np.array(
        [factorial(size) * factorial(count - 1 - size) / factorial(count) for size in range(count)]
    )
    values = []
    for place in range(count):
        pairs = worth.reshape(-1, 2, 1 << place)
        before = sizes.reshape(-1, 2, 1 << place)[:, 0]
        values.append(float(((pairs[:, 1] - pairs[:, 0]) * shares[before]).sum()))
    return values
