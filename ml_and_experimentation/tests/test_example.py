import pytest

from fraud_ml.example import CARD, DAY, follow
from fraud_prevention_pipeline.scorecard import current


@pytest.fixture(scope="module")
def story() -> dict:
    return follow(CARD, DAY)


def test_the_profile_holds_what_came_before_the_attack(story: dict) -> None:
    assert story["profile_before"]["payments"] == len(story["history"])
    first = story["attack"][0]
    assert first["payment"]["device_id"] not in story["profile_before"]["devices"]
    assert first["features"]["device_days"] == 0


def test_the_points_add_up_to_the_probability(story: dict) -> None:
    for step in story["attack"]:
        odds = step["probability"] / (1 - step["probability"])
        from_points = 2.718281828 ** (story["base"] + sum(step["points"].values()))
        assert from_points == pytest.approx(odds, rel=0.02)


def test_the_percentage_points_add_up_to_the_probability(story: dict) -> None:
    for step in story["attack"]:
        total = sum(step["percentage_points"].values())
        assert total == pytest.approx(100 * step["probability"], abs=0.1)


def test_every_step_of_the_attack_raises_an_alert(story: dict) -> None:
    assert len(story["attack"]) > 1
    assert all(step["expected_loss"] > current().review_cost for step in story["attack"])


def test_a_card_that_nobody_attacked_has_no_story() -> None:
    with pytest.raises(ValueError, match="Nobody attacked"):
        follow(CARD, DAY - 1)
