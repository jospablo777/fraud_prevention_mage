"""The scenarios of the page "How it decides" and what the scorecard says about them."""

import pytest

from fraud_prevention_pipeline.scorecard import current
from risk_viewer import playground
from risk_viewer.playground import SCENARIOS, Attempt


def expected_loss(attempt: Attempt) -> float:
    card = current()
    points = card.points([playground.features_of(attempt)])
    return float(card.probability(points)[0]) * (attempt.amount + card.fraud_fee)


@pytest.mark.parametrize(
    ("scenario", "alert"),
    [
        ("Lunch as usual", False),
        ("Dinner on holiday", False),
        ("Stolen number", True),
        ("Account takeover", True),
        ("Stolen card", False),
    ],
)
def test_scenarios_do_what_their_names_say(scenario: str, alert: bool) -> None:
    assert (expected_loss(SCENARIOS[scenario]) > current().review_cost) == alert


def test_the_cardholder_has_habits() -> None:
    features = playground.features_of(Attempt())
    assert features["history_days"] == 14
    assert features["shop_days"] == pytest.approx(14, abs=0.01)
    assert features["payments_1h"] == 1


def test_repeated_payments_add_up() -> None:
    features = playground.features_of(SCENARIOS["Bot with card numbers"])
    assert features["small_payments_1h"] == features["same_amount_1h"] == 4
    assert features["minutes_since_last"] == 4
