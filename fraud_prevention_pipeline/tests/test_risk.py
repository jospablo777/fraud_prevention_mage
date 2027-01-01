"""The levels of risk, and the points of a scorecard as percentage points."""

from itertools import permutations
from statistics import mean

import numpy as np
import pytest

from fraud_prevention_pipeline.risk import (
    LEVELS,
    chance,
    level,
    level_numbers,
    likely_share,
    percentage_points,
)
from fraud_prevention_pipeline.scorecard import current

BASE = -6.0
POINTS = {"country": 3.6, "device": 2.5, "chip": -1.7, "hour": 0.4, "nothing": 0.0}


@pytest.mark.parametrize(
    ("probability", "name"),
    [
        (0.0, "low"),
        (0.0494, "low"),
        (0.05, "medium"),
        (0.4994, "medium"),
        (0.5, "high"),
        (1, "high"),
    ],
)
def test_a_level_begins_at_its_start(probability: float, name: str) -> None:
    assert level(probability).name == name


def test_a_level_fits_the_number_on_the_page() -> None:
    assert f"{0.49982:.1%}" == "50.0%"
    assert level(0.49982).name == "high"


def test_many_payments_get_the_levels_that_one_gets() -> None:
    chances = [0.0, 0.0494, 0.04951, 0.05, 0.4994, 0.49951, 0.5, 1.0]
    numbers = level_numbers(np.array(chances))
    assert [LEVELS[number] for number in numbers] == [level(one) for one in chances]


def test_levels_go_up() -> None:
    starts = [one.start for one in LEVELS]
    assert starts == sorted(starts)
    assert starts[0] == 0


@pytest.mark.parametrize(
    ("count", "total"), [(0, 1), (0, 10), (1, 29), (5, 10), (81, 263), (10, 10)]
)
def test_the_likely_shares_are_those_of_scipy(count: int, total: int) -> None:
    stats = pytest.importorskip("scipy.stats")
    expected = stats.binomtest(count, total).proportion_ci(method="wilson")
    assert likely_share(count, total) == pytest.approx((expected.low, expected.high), abs=1e-6)


def test_without_cases_every_share_is_likely() -> None:
    assert likely_share(0, 0) == (0.0, 1.0)


def test_percentage_points_are_the_mean_over_all_orders() -> None:
    """The definition of the Shapley value, computed in the slow way."""
    steps: dict[str, list[float]] = {name: [] for name in POINTS}
    for order in permutations(POINTS):
        at = BASE
        for name in order:
            steps[name].append(chance(at + POINTS[name]) - chance(at))
            at += POINTS[name]
    expected = {name: mean(each) for name, each in steps.items()}
    assert percentage_points(BASE, POINTS) == pytest.approx(expected)


def test_percentage_points_sum_to_the_distance_from_an_average_payment() -> None:
    card = current()
    points = {name: (place % 5) - 1.5 for place, name in enumerate(card.features)}
    parts = percentage_points(card.base, points)
    assert list(parts) == list(card.features)
    total = chance(card.base + sum(points.values()))
    assert sum(parts.values()) == pytest.approx(total - chance(card.base))


def test_percentage_points_keep_the_sign_and_the_order_of_the_points() -> None:
    parts = percentage_points(BASE, POINTS)
    assert sorted(parts, key=parts.get) == sorted(POINTS, key=POINTS.get)
    assert parts["chip"] < 0 == parts["nothing"] < parts["hour"]
