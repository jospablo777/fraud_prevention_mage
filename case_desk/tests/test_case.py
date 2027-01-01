"""The sentences and the small sums of the page of a case."""

from __future__ import annotations

from datetime import UTC, datetime
from itertools import product

import pytest

from case_desk import case
from case_desk.advice import MOST, check, checks
from fraud_prevention_pipeline.explanations import THEME
from fraud_prevention_pipeline.features import CHANNELS, FEATURES
from fraud_prevention_pipeline.risk import LEVELS

PAYMENT = {"city": "Madrid", "event_time": datetime(2026, 3, 2, 3, 5, tzinfo=UTC)}


@pytest.fixture(scope="module")
def values(alerts) -> dict:
    return next(iter(alerts.values()))["evidence"]["values"]


@pytest.mark.parametrize(
    ("points", "text"),
    [
        ({"Amount": 40}, "The amount raises it most."),
        (
            {"Device and channel": 30, "Place": 12, "Pace": 3},
            "The device and channel raise it most, then the place.",
        ),
        (
            {"Amount": 20, "Time and history": -8, "Place": -2},
            "The amount raises it most. The time and history lower it.",
        ),
        ({"Amount": 0.4}, "No part of the payment raises the score by a whole percentage point."),
    ],
)
def test_the_headline_names_what_matters(points: dict, text: str) -> None:
    groups = [{"theme": theme, "points": value} for theme, value in points.items()]
    assert case.headline(groups) == text


def test_every_level_has_a_sentence_with_and_without_the_label() -> None:
    wanted = set(product((True, False), (one.name for one in LEVELS)))
    assert set(case.UNUSUAL) == wanted
    # A rare payment is not a wrong one, and a common one is not a right one.
    assert not [text for text in case.UNUSUAL.values() if "normal" in text.lower()]


@pytest.mark.parametrize(
    ("number", "text"), [(3.2, "3"), (47.4, "47"), (112, "110"), (2345, "2,300"), (98765, "99,000")]
)
def test_a_rough_number_has_two_digits(number: float, text: str) -> None:
    assert case._about(number) == text


def test_a_value_finds_its_bar() -> None:
    bars = {
        "edges": {"amount": [1, 2, 5], "device_days": [0.001, 1]},
        "names": {"channel": ["chip", "online"]},
        "with_missing": ["device_days"],
    }
    found = [case.bar_of("amount", value, bars) for value in (0.5, 1, 1.5, 5, 80)]
    assert found == [0, 1, 1, 3, 3]
    # The first bar holds the payments without a value.
    assert [case.bar_of("device_days", value, bars) for value in (None, 0, 3)] == [0, 1, 3]
    assert [case.bar_of("channel", value, bars) for value in ("chip", "online", "post")] == [
        0,
        1,
        2,
    ]


def test_the_next_level_is_one_step_away() -> None:
    assert [case.next_level(one.name) for one in LEVELS] == ["medium", "low", "medium"]


def test_every_reason_has_a_check(values) -> None:
    for feature, channel in product(FEATURES, CHANNELS):
        text = check(feature, values | {"channel": channel}, PAYMENT)
        if feature == "channel" and channel != "swipe":
            assert text is None, "Nobody can do anything about a card that paid online"
        else:
            assert text.endswith((".", "?"))


def test_the_checks_are_few_and_about_different_things(values) -> None:
    points = {name: 20 - place for place, name in enumerate(FEATURES)}
    found = checks(points, values, PAYMENT)
    assert len(found) == MOST
    assert len({THEME[one["feature"]] for one in found}) == MOST
    assert found[0]["feature"] == FEATURES[0]
    assert checks(dict.fromkeys(FEATURES, 0.9), values, PAYMENT) == []
