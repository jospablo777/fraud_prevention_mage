"""The measures that compare simulated with real payments."""

import numpy as np
import pytest

from data_synthesizer.rhythm import day_start
from fraud_ml import realism


def test_hours_are_those_of_the_clock() -> None:
    half_past_nine = day_start(3) + 5.5 * realism.HOUR_MS  # a simulated day starts at 04:00
    found = realism.hours(np.full(48, half_past_nine, dtype=np.int64))
    assert found[9] == realism.DAY_HOURS
    assert sum(found) == realism.DAY_HOURS


def test_sizes_of_attacks_add_up_to_all_of_them() -> None:
    found = realism.attack_sizes(np.array([1, 1, 2, 4, 5, 9, 21, 1]))
    assert found == {
        "1": 0.375,
        "2": 0.125,
        "3": 0.0,
        "4 or 5": 0.25,
        "6 to 10": 0.125,
        "more": 0.125,
    }


def test_repeated_amounts_are_counted_to_the_cent() -> None:
    assert realism.repeated(np.array([100, 101, 9999, 9999])) == {"1.00": 0.25, "99.99": 0.5}


def test_percentiles_are_in_euros() -> None:
    assert realism.amounts(np.arange(0, 10_100, 100))[49] == pytest.approx(50.0)
