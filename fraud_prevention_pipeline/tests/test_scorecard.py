import json
from pathlib import Path

import numpy as np
import pytest

from fraud_prevention_pipeline.explanations import (
    THEME,
    THEMES,
    sentence,
    usual_amount,
    value_text,
)
from fraud_prevention_pipeline.features import FEATURES, observe
from fraud_prevention_pipeline.scorecard import Scorecard, Versions, current

SMALL = {
    "version": "test",
    "base": -2.0,
    "policy": {"review_cost": 5.0, "fraud_fee": 25.0},
    "features": ["amount", "channel"],
    "terms": [
        {
            "axes": [{"feature": "amount", "cuts": [10.0, 100.0]}],
            "points": [9.0, -1.0, 0.5, 2.0, 8.0],
        },
        {
            "axes": [{"feature": "channel", "names": ["chip", "online"]}],
            "points": [7.0, -0.5, 1.0, 6.0],
        },
        {
            "axes": [
                {"feature": "amount", "cuts": [50.0]},
                {"feature": "channel", "names": ["chip", "online"]},
            ],
            "points": [[0, 0, 0, 0], [0, 0, 0.2, 0], [0, 0, 0.8, 0], [0, 0, 0, 0]],
        },
    ],
}


def test_points_are_read_from_the_tables() -> None:
    card = Scorecard(SMALL)
    payments = [
        {"amount": 5.0, "channel": "chip"},
        {"amount": 10.0, "channel": "online"},  # a cut belongs to the range above it
        {"amount": 500.0, "channel": "online"},
        {"amount": None, "channel": "fax"},
        {"amount": 99.9, "channel": None},
    ]
    points = card.points(payments)
    expected = [[-1.0, -0.5, 0], [0.5, 1.0, 0.2], [2.0, 1.0, 0.8], [9.0, 6.0, 0], [0.5, 7.0, 0]]
    np.testing.assert_allclose(points, expected)
    assert card.probability(points)[0] == pytest.approx(1 / (1 + np.exp(3.5)))
    np.testing.assert_allclose(card.by_feature(points)[1], [0.6, 1.1])


def test_columns_and_payments_give_the_same_points() -> None:
    card = Scorecard(SMALL)
    payments = [{"amount": 5.0, "channel": "chip"}, {"amount": None, "channel": "online"}]
    columns = {"amount": np.array([5.0, np.nan]), "channel": ["chip", "online"]}
    np.testing.assert_array_equal(card.points(payments), card.points(columns))


def test_a_table_that_does_not_fit_is_refused() -> None:
    broken = json.loads(json.dumps(SMALL))
    broken["terms"][0]["points"].pop()
    with pytest.raises(ValueError, match="amount"):
        Scorecard(broken)


def test_the_shipped_versions_belong_to_the_shipped_card() -> None:
    """Their mean is the scorecard, also for a payment with no device and no payment before."""
    golden = list(json.loads(Path(__file__).with_name("golden.json").read_text()).values())
    card, each = current(), Versions.load().probability(golden)
    assert each.shape == (len(golden), 8)
    together = np.log(each / (1 - each)).mean(axis=1)
    np.testing.assert_allclose(together, card.base + card.points(golden).sum(axis=1), atol=0.002)


def test_the_shipped_card_scores_what_the_stream_computes() -> None:
    card = current()
    assert set(card.features) <= set(FEATURES)
    assert card.review_cost > 0


def test_the_shipped_card_tells_an_attack_from_a_habit(payment) -> None:
    """Ten days of lunches, then either one more or a night on somebody else's computer."""
    profile = None
    for day in range(10, 20):
        _, profile = observe(profile, payment(event_time=f"2026-03-{day}T12:00:00.000Z"))
    copy = json.loads(json.dumps(profile))
    usual, _ = observe(profile, payment(event_time="2026-03-20T12:10:00.000Z"))
    odd, _ = observe(
        copy,
        payment(
            event_time="2026-03-20T03:10:00.000Z",
            amount=899.0,
            category="electronics",
            channel="online",
            device_id="unknown",
            country="US",
            latitude=40.71,
            longitude=-74.01,
        ),
    )
    probability = current().probability(current().points([usual, odd]))
    assert probability[0] < 0.001
    assert probability[1] > 0.5


def test_every_feature_has_a_sentence(payment) -> None:
    first, profile = observe(None, payment())
    second, _ = observe(profile, payment(channel="online", device_id="phone"))
    for features in (first, second):
        for name in FEATURES:
            assert sentence(name, features).strip()
    assert sentence("device_days", second) == "First payment with this device"
    assert sentence("minutes_since_last", first) == "First payment of the card"
    assert sentence("payments_1h", second) == "2 payments in the last hour"
    assert sentence("amount", second | {"amount": 1223.71}) == "Amount of €1,223.71"


def test_every_feature_has_one_theme() -> None:
    assert sorted(name for names in THEMES.values() for name in names) == sorted(FEATURES)
    assert THEME["travel_kmh"] == "Place"


def test_every_value_has_a_short_text(payment) -> None:
    first, profile = observe(None, payment())
    second, _ = observe(profile, payment(channel="online", device_id="phone", amount=1250.0))
    for features in (first, second):
        for name in FEATURES:
            assert value_text(name, features[name]).strip()
    assert value_text("amount", second["amount"]) == "€1,250"
    assert value_text("device_days", first["device_days"]) == "no device"
    assert value_text("minutes_since_last", None) == "first payment"
    assert value_text("minutes_since_last", 20160) == "14 days"
    assert value_text("shop_days", 14.0) == "14 days or more"
    assert value_text("times_usual_amount", 0.031) == "0.031 times"


def test_the_usual_amount_is_what_the_feature_compares_with(payment) -> None:
    profile = None
    for day in range(10, 20):
        _, profile = observe(profile, payment(event_time=f"2026-03-{day}T12:00:00.000Z", amount=50))
    features, _ = observe(profile, payment(event_time="2026-03-20T12:00:00.000Z", amount=500))
    # Ten payments of 50 and three of 22, which every new card starts with.
    assert usual_amount(features) == pytest.approx(51 ** (10 / 13) * 23 ** (3 / 13) - 1, rel=1e-3)
