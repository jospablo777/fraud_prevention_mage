"""Finds changes of level with River, and the hour at which they began with ruptures.

Sources:
  Bifet and Gavaldà (2007), Learning from Time-Changing Data with Adaptive Windowing (ADWIN),
      https://doi.org/10.1137/1.9781611972771.42
  Montiel et al. (2020), River: machine learning for streaming data in Python,
      https://arxiv.org/abs/2012.04740
  Truong et al. (2020), Selective review of offline change point detection methods, by the
      authors of ruptures, https://arxiv.org/abs/1801.00718
"""

from collections.abc import Callable

import numpy as np
import pandas as pd
import ruptures
from river.drift import ADWIN

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

# A count of events varies by its square root, and a volume by a share of itself. These
# functions give each signal the same spread at every level. The one for a count is from Anscombe
# (1948), The Transformation of Poisson, Binomial and Negative-Binomial Data,
# https://doi.org/10.1093/biomet/35.3-4.246
SPREAD = {
    "payments": np.log,
    "online": lambda share: share,
    "without_device": lambda share: share,
    "amount": np.log1p,
    "score": lambda log_odds: log_odds,
    "alerts": lambda number: 2 * np.sqrt(number + 0.375),
}
FURTHEST = 6.0  # Standard deviations. One wild hour must not count like a change of level.
SHORTEST = 3  # hours

# With 2,000 payments an hour a detector sees changes that nobody needs to hear of. A change
# is worth a message from this size on: a part of the usual level, or a distance from it.
PART = {"payments": 0.1, "amount": 0.1, "alerts": 0.5}
DISTANCE = {"online": 0.03, "without_device": 0.03, "score": 0.2}  # the score in log-odds


@transformer
def find_shifts(hours: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """One row per signal and change of level, from the start of the reference to now.

    Every hour is compared with the same hour of the reference days, which removes the rhythm
    of the day. ADWIN keeps a window of the latest hours and drops its older part when its
    mean is another one. All hours are read again in each run, so a run needs no memory of the
    one before and always gives the same result.

    `size` counts how many times the change is as large as the smallest one worth a message.
    """
    rows = []
    clock = hours.hour.dt.hour
    for signal, spread in SPREAD.items():
        levels = pd.DataFrame({"now": hours[signal]})
        levels["usual"] = clock.map(levels.now[hours.is_reference].groupby(clock).mean())
        distance = _from_usual(spread(hours[signal]), hours).to_numpy()

        def size(first: int, last: int, signal: str = signal, levels: pd.DataFrame = levels):
            return _size(signal, *levels.iloc[first:last].mean())

        for found, start, before, after in _changes_of_level(distance, size):
            now = levels.iloc[start : found + 1].mean()
            rows.append(
                {
                    "signal": signal,
                    "found_at": hours.hour.iloc[found],
                    "started_at": hours.hour.iloc[start],
                    "value": now.now,
                    "usual": now.usual,
                    "size": after - before,
                    "is_back": abs(after) < 1,
                }
            )
    columns = ["signal", "found_at", "started_at", "value", "usual", "size", "is_back"]
    return pd.DataFrame(rows, columns=columns)


def _size(signal: str, value: float, usual: float) -> float:
    """How far a level is from the usual one, as a multiple of what is worth a message."""
    if signal in DISTANCE:
        return (value - usual) / DISTANCE[signal]
    # Half an event more keeps hours without any alert from being endlessly far away.
    return np.log((value + 0.5) / (usual + 0.5)) / np.log(1 + PART[signal])


def _from_usual(values: pd.Series, hours: pd.DataFrame) -> pd.Series:
    """Standard deviations from the mean of the same hour on the reference days.

    Two weeks give 14 values per hour, too few for a variance. Its neighbours share theirs.
    """
    clock = hours.hour.dt.hour
    usual = values[hours.is_reference].groupby(clock)
    variance = usual.var()
    around = variance + np.roll(variance, 1) + np.roll(variance, -1)
    distance = (values - clock.map(usual.mean())) / clock.map(np.sqrt(around / 3))
    return distance.fillna(0).clip(-FURTHEST, FURTHEST)


def _changes_of_level(
    distance: np.ndarray, size: Callable[[int, int], float]
) -> list[tuple[int, int, float, float]]:
    """The hour at which each change was found, its first hour, and the sizes before and after.

    ADWIN says that the mean changed and ruptures splits the hours where it did.
    """
    changes, begin, window = [], 0, _window()
    for place, value in enumerate(distance):
        window.update(value)
        if not window.drift_detected or place - begin < 2 * SHORTEST:
            continue
        level = distance[begin : place + 1]
        search = ruptures.Binseg(model="l2", min_size=SHORTEST, jump=1).fit(level.reshape(-1, 1))
        [split, _] = search.predict(n_bkps=1)
        before, after = size(begin, begin + split), size(begin + split, place + 1)
        if abs(after - before) < 1:
            continue
        begin += split
        changes.append((place, begin, before, after))
        window = _window()
        for known in distance[begin : place + 1]:
            window.update(known)
    return changes


def _window() -> ADWIN:
    """`delta` is the chance of a false alarm in each check. On 84 calm days of four banks
    this one gave the fewest that still found every fault within seven hours."""
    return ADWIN(delta=1e-4, clock=1, grace_period=5, min_window_length=2)


@test
def starts_before_it_is_found(shifts: pd.DataFrame, *args) -> None:
    wrong = int((shifts.started_at > shifts.found_at).sum())
    assert wrong == 0, f"{wrong} changes start after they were found"


@test
def is_worth_a_message(shifts: pd.DataFrame, *args) -> None:
    small = int((shifts["size"].abs() < 1).sum())
    assert small == 0, f"{small} changes are too small to matter to anybody"
