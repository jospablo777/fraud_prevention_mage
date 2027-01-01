"""The order of the cases, for a handful of them."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from case_desk.queue import LONGEST, sort


def a_case(name: str, probability: float, loss: float, hour: int = 0, **other) -> dict:
    return {
        "payment_id": name,
        "probability": probability,
        "expected_loss": loss,
        "event_time": datetime(2026, 3, 2, hour, tzinfo=UTC),
        "unusual": None,
        "second": None,
        "state": None,
        **other,
    }


def cases() -> list[dict]:
    return [
        a_case("large and unlikely", 0.02, 900, 1),
        a_case("small and sure", 0.99, 30, 2, second=0.9),
        a_case("middle", 0.3, 200, 3, unusual=True, second=0.02, state="asked"),
        a_case("red and large", 0.6, 400, 4, unusual=False, state="open"),
    ]


@pytest.mark.parametrize(
    ("order", "names"),
    [
        ("level", ["red and large", "small and sure", "middle", "large and unlikely"]),
        ("risk", ["small and sure", "red and large", "middle", "large and unlikely"]),
        ("loss", ["large and unlikely", "red and large", "middle", "small and sure"]),
        ("newest", ["red and large", "middle", "small and sure", "large and unlikely"]),
    ],
)
def test_each_order_has_its_first_case(order: str, names: list[str]) -> None:
    assert [one["payment_id"] for one in sort(cases(), order, "all")["cases"]] == names


def test_the_headings_sum_the_cases_below_them() -> None:
    assert sort(cases(), "level", "all")["groups"] == [
        {"level": "high", "cases": 2, "loss": 430},
        {"level": "medium", "cases": 1, "loss": 200},
        {"level": "low", "cases": 1, "loss": 900},
    ]
    assert sort(cases(), "loss", "high")["groups"] == [{"level": None, "cases": 2, "loss": 430}]


@pytest.mark.parametrize(
    ("only", "names"),
    [
        ("high", ["red and large", "small and sure"]),
        ("unusual", ["middle"]),
        ("differs", ["middle"]),
        ("waiting", ["middle"]),
    ],
)
def test_a_filter_counts_what_it_shows(only: str, names: list[str]) -> None:
    found = sort(cases(), "level", only)
    assert [one["payment_id"] for one in found["cases"]] == names
    assert found["counts"][only] == len(names)
    assert found["counts"]["all"] == 4


def test_a_long_list_is_cut_but_counted() -> None:
    many = [a_case(str(number), 0.9, number) for number in range(LONGEST + 20)]
    found = sort(many, "level", "all")
    assert len(found["cases"]) == LONGEST
    assert found["groups"][0]["cases"] == len(many)
    assert found["cases"][0]["expected_loss"] == len(many) - 1
