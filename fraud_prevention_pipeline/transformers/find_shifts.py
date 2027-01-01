"""Finds changes of level with River, the hour at which they began with ruptures, and their end.

Sources:
  Bifet and Gavaldà (2007), Learning from Time-Changing Data with Adaptive Windowing (ADWIN),
      https://doi.org/10.1137/1.9781611972771.42
  Montiel et al. (2020), River: machine learning for streaming data in Python,
      https://arxiv.org/abs/2012.04740
  Truong et al. (2020), Selective review of offline change point detection methods, by the
      authors of ruptures, https://arxiv.org/abs/1801.00718
  Page (1954), Continuous Inspection Schemes, https://doi.org/10.1093/biomet/41.1-2.100
"""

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
SHORTEST, DAY = 3, 24  # hours
ENOUGH = 25.0  # Evidence for the end of a change or for another one, as a natural logarithm.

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
    for name in SPREAD:
        signal = _Signal(name, hours)
        for found, start, before, after in _changes_of_level(signal):
            now, usual = signal.level(start, found + 1)
            rows.append(
                {
                    "signal": name,
                    "found_at": hours.hour.iloc[found],
                    "started_at": hours.hour.iloc[start],
                    "value": now,
                    "usual": usual,
                    "size": after - before,
                    "is_back": abs(after) < 1,
                }
            )
    columns = ["signal", "found_at", "started_at", "value", "usual", "size", "is_back"]
    return pd.DataFrame(rows, columns=columns)


class _Signal:
    """One signal next to what is usual at the same hour of the day.

    `distances` has the standard deviations between each hour and its usual value, and `calm`
    those of the reference.
    """

    def __init__(self, name: str, hours: pd.DataFrame) -> None:
        self.name, clock = name, hours.hour.dt.hour
        tested = hours[name][hours.is_reference]
        payments = hours.payments[hours.is_reference]
        spread = SPREAD[name](tested).groupby(clock)
        # Two weeks give 14 values per hour, too few for a variance. Its neighbors share theirs.
        variance = spread.var()
        around = variance + np.roll(variance, 1) + np.roll(variance, -1)
        self.now = hours[name]
        self.usual = clock.map(tested.groupby(clock).mean())
        self.mean, self.deviation = clock.map(spread.mean()), clock.map(np.sqrt(around / 3))
        self.payments = clock.map(payments.groupby(clock).mean())
        self.distances = self._distances(self.now)
        self.calm = self.distances[hours.is_reference]

    def _distances(self, values: pd.Series) -> np.ndarray:
        distances = (SPREAD[self.name](values) - self.mean) / self.deviation
        return distances.fillna(0).clip(-FURTHEST, FURTHEST).to_numpy()

    def level(self, first: int, last: int) -> tuple[float, float]:
        """The mean of some hours, and what is usual for them."""
        return self.now.iloc[first:last].mean(), self.usual.iloc[first:last].mean()

    def size(self, first: int, last: int) -> float:
        """How far a level is from the usual one, as a multiple of what is worth a message."""
        value, usual = self.level(first, last)
        if self.name in DISTANCE:
            return (value - usual) / DISTANCE[self.name]
        return np.log(_times(value, usual)) / np.log(1 + PART[self.name])

    def if_lasting(self, first: int, last: int) -> np.ndarray:
        """The distances that all hours would have at the level of some of them.

        More alerts come with more payments, and at night there are few of both. So a quiet
        night does not say that they are over.
        """
        value, usual = self.level(first, last)
        if self.name in DISTANCE:
            return self._distances(self.usual + value - usual)
        if self.name == "alerts" and value > usual:
            part = self.payments / self.payments.iloc[first:last].mean()
            return self._distances(self.usual + (value - usual) * part)
        return self._distances(self.usual * _times(value, usual))

    def evidence(self, first: int, last: int, before: int = 0) -> float:
        """How much better some hours are explained by a level than by the usual one: by their
        own, or by that of the same number of hours some time before."""
        level = self.if_lasting(first - before, last - before)[first:last]
        return _evidence(level, self.distances[first:last]).sum()


def _times(value: float, usual: float) -> float:
    """Half an event more keeps hours without any alert from being endlessly far away."""
    return (value + 0.5) / (usual + 0.5)


def _evidence(level: np.ndarray, distances: np.ndarray) -> np.ndarray:
    """How much better a changed level explains each hour than the usual one, as a logarithm.

    At night there are few payments and each share varies more. The two levels are then harder
    to tell apart, and an hour counts less.
    """
    return level * (distances - level / 2)


def _changes_of_level(signal: _Signal) -> list[tuple[int, int, float, float]]:
    """The hour at which each change was found, its first hour, and the sizes before and after.

    ADWIN says that the mean changed and ruptures splits the hours where it did. After a short
    change ADWIN has too few of its hours to see the end. The usual level is known, so
    `_WayBack` needs three hours as a rule.
    """
    changes, begin, since, window, way_back = [], 0, 0, _window(), None
    for place, distance in enumerate(signal.distances):
        window.update(distance)
        if way_back:
            way_back.update(place)
        if way_back and way_back.is_over:
            split = way_back.start
        elif window.drift_detected and place - begin >= 2 * SHORTEST:
            level = signal.distances[begin : place + 1].reshape(-1, 1)
            search = ruptures.Binseg(model="l2", min_size=SHORTEST, jump=1).fit(level)
            split = begin + search.predict(n_bkps=1)[0]
        else:
            continue
        before, after = signal.size(begin, split), signal.size(split, place + 1)
        is_back = abs(after) < 1
        if way_back and not _is_clear(signal, since, split, place + 1, is_back):
            continue
        is_news = way_back is not None if is_back else abs(after - before) >= 1
        if is_news:
            if not way_back and split - begin >= DAY:
                since = split  # Otherwise a change goes on after a pause, such as a night.
            begin = split
            changes.append((place, begin, before, after))
            # After an end ADWIN gets the calm days again. The few hours since then are not
            # enough for it to see a change that follows soon.
            known = [signal.calm] if is_back else []
            window = _window()
            for distance in np.concatenate([*known, signal.distances[begin : place + 1]]):
                window.update(distance)
        elif not way_back:
            continue
        way_back = None if is_back else _WayBack(signal, split, place + 1)
    return changes


def _is_clear(signal: _Signal, since: int, first: int, last: int, is_back: bool) -> bool:
    """Whether some hours are enough to call a change over, or to give it another level."""
    if not is_back:
        # By chance a few hours can lie far from the usual level.
        return signal.evidence(first, last) > ENOUGH
    if first - DAY < since or last - first >= DAY:
        return True
    # A change can pause at night. It is over if these hours are not as quiet as a day before.
    return -signal.evidence(first, last, before=DAY) > ENOUGH


class _WayBack:
    """Page's test, which adds up the evidence that a changed level is the usual one again.

    The sum starts again at zero when the changed level explains more. `start` is the first
    hour at the usual level, as far as the hours so far tell.
    """

    def __init__(self, signal: _Signal, first: int, last: int) -> None:
        """The level of the change is that of the hours from `first` to before `last`."""
        self.evidence = -_evidence(signal.if_lasting(first, last), signal.distances)
        self.sum, self.start, self.hours = 0.0, first + 1, 0
        for known in range(first, last):
            self.update(known)

    def update(self, place: int) -> None:
        self.sum += self.evidence[place]
        self.hours = place + 1 - self.start
        if self.sum <= 0:
            self.sum, self.start, self.hours = 0.0, place + 1, 0

    @property
    def is_over(self) -> bool:
        return self.sum > ENOUGH and self.hours >= SHORTEST


def _window() -> ADWIN:
    """`delta` is the chance of a false alarm in each check. On 84 calm days of four banks
    this one gave the fewest that still found every fault within eight hours."""
    return ADWIN(delta=1e-4, clock=1, grace_period=5, min_window_length=2)


@test
def starts_before_it_is_found(shifts: pd.DataFrame, *args) -> None:
    wrong = int((shifts.started_at > shifts.found_at).sum())
    assert wrong == 0, f"{wrong} changes start after they were found"


@test
def is_worth_a_message(shifts: pd.DataFrame, *args) -> None:
    """The way back to the usual level matters however long it is."""
    small = sum(abs(one.size) < 1 for one in shifts.itertuples() if not one.is_back)
    assert small == 0, f"{small} changes are too small to matter to anybody"
