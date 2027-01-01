"""A payment is placed beside the kind of theft that it resembles the most."""

import numpy as np

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.patterns import FURTHEST, OF_A_CHANNEL, match, numbers, points


def payments(*changes: dict) -> dict[str, list]:
    """Small payments with a chip at home, and what is different about each of them."""
    usual = dict.fromkeys(FEATURES, 1.0) | {"channel": "chip", "category": "groceries"}
    return {name: [(usual | one)[name] for one in changes] for name in FEATURES}


ABROAD = {"amount": 900.0, "country_days": 0.0, "channel": "online"}
COLUMNS = payments({}, {"amount": 40.0}, ABROAD, ABROAD | {"amount": 700.0})
MEAN, DEVIATION = numbers(COLUMNS).mean(axis=0), numbers(COLUMNS).std(axis=0) + 0.5


def test_a_payment_gets_the_closest_pattern() -> None:
    home, _, abroad, _ = points(COLUMNS, MEAN, DEVIATION)
    groups = [
        {"number": 4, "center": home.tolist(), "reach": 0.01},
        {"number": 2, "center": abroad.tolist(), "reach": 1.0},
    ]
    facts = {"mean": MEAN.tolist(), "deviation": DEVIATION.tolist(), "groups": groups}
    found, is_inside = match(COLUMNS, facts)
    assert found.tolist() == [4, 4, 2, 2]
    assert is_inside.tolist() == [True, False, True, True], "Each pattern has its own reach"


def test_one_extreme_value_does_not_hide_the_other_details() -> None:
    usual, extreme = points(payments({}, {"amount": 1e9}), MEAN, DEVIATION)
    assert np.abs(extreme).max() == FURTHEST
    assert (usual != extreme).sum() == 1


def test_another_channel_is_a_large_step() -> None:
    chip, online = points(payments({}, {"channel": "online"}), MEAN, DEVIATION)
    assert np.isclose(np.linalg.norm(chip - online), OF_A_CHANNEL * np.sqrt(2))
