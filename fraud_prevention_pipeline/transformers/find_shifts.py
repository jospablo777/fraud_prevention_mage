"""Did something go to another level, and at which hour? River finds it, ruptures dates it."""

import numpy as np
import pandas as pd
import ruptures
from river.drift import ADWIN

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

# A count of events varies by its square root, and a volume by a share of itself. These
# functions give each signal the same spread at every level.
SPREAD = {
    "payments": np.log,
    "online": lambda share: share,
    "without_device": lambda share: share,
    "amount": np.log1p,
    "score": lambda log_odds: log_odds,
    "alerts": lambda number: 2 * np.sqrt(number + 0.375),
}
FURTHEST = 6.0  # Standard deviations. One wild hour must not count like a change of level.
SMALLEST = 0.75
SHORTEST = 3  # hours


@transformer
def find_shifts(hours: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """One row per signal and change of level, from the start of the reference to now.

    Every hour is compared with the same hour of the reference days, which removes the rhythm
    of the day. ADWIN keeps a window of the latest hours and drops its older part when its
    mean is another one. All hours are read again in each run, so a run needs no memory of the
    one before and always gives the same result.
    """
    rows = []
    for signal, spread in SPREAD.items():
        distance = _from_usual(spread(hours[signal]), hours).to_numpy()
        for found, start, before, after in _changes_of_level(distance):
            now = hours.iloc[start : found + 1]
            same_hours = hours[hours.is_reference].groupby(hours.hour.dt.hour)[signal].mean()
            rows.append(
                {
                    "signal": signal,
                    "found_at": hours.hour.iloc[found],
                    "started_at": hours.hour.iloc[start],
                    "value": now[signal].mean(),
                    "usual": same_hours.loc[now.hour.dt.hour].mean(),
                    "size": after - before,
                    "is_back": abs(after) < SMALLEST,
                }
            )
    columns = ["signal", "found_at", "started_at", "value", "usual", "size", "is_back"]
    return pd.DataFrame(rows, columns=columns)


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


def _changes_of_level(distance: np.ndarray) -> list[tuple[int, int, float, float]]:
    """The place at which each change was found, its start, and the levels before and after."""
    changes, begin, window = [], 0, _window()
    for place, value in enumerate(distance):
        window.update(value)
        if not window.drift_detected or place - begin < 2 * SHORTEST:
            continue
        level = distance[begin : place + 1]
        search = ruptures.Binseg(model="l2", min_size=SHORTEST, jump=1).fit(level.reshape(-1, 1))
        [split, _] = search.predict(n_bkps=1)
        before, after = level[:split].mean(), level[split:].mean()
        if abs(after - before) < SMALLEST:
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
