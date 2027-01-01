"""Answers to "what if", checked against the scorecard that the streams use."""

from __future__ import annotations

from math import nan
from typing import Any

import numpy as np
import pytest

from case_desk.questions import (
    ENOUGH_VERSIONS,
    LEVEL,
    TEXTS,
    Questions,
    _closest,
    _where,
    checked,
)
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.risk import level, level_numbers
from fraud_prevention_pipeline.usual import Usual
from fraud_prevention_pipeline.whatif import COUNTS


@pytest.fixture(scope="module")
def desk() -> Questions:
    return Questions()


@pytest.fixture(scope="module")
def usual(content) -> Usual:
    [forest] = content["analysis.forests"]
    return Usual.read(bytes.fromhex(forest["file"].removeprefix("\\x")))


@pytest.fixture(scope="module")
def payments(alerts) -> list[dict[str, Any]]:
    """The details of forty flagged payments, with all levels among them."""
    chosen = [one["evidence"]["values"] for one in list(alerts.values())[:40]]
    assert {level(Questions().score(one)).name for one in chosen} == set(LEVEL)
    return chosen


def test_a_change_gives_the_score_of_the_payment_that_results(desk, usual, payments) -> None:
    for values in payments:
        answer = desk.if_changed(values, {"amount": 20, "shop_days": 7}, usual)
        if answer["probability"] is None:
            continue
        assert answer["probability"] == pytest.approx(desk.score(answer["values"]))
        whole = 100 * (answer["probability"] - answer["was"])
        assert sum(one["points"] for one in answer["effects"]) == pytest.approx(whole)
        assert answer["level"] == level(answer["probability"]).name
        assert 0 <= answer["versions"] <= 8


def test_the_details_that_follow_from_a_change_are_named(desk, payments) -> None:
    for values in payments:
        answer = desk.if_changed(values, {"amount": values["amount"] + 1000}, None)
        moved = {one["feature"] for one in answer["moved"]}
        assert {"spent_24h", "times_usual_amount"} <= moved
        assert "amount" not in moved
        assert answer["values"]["spent_24h"] == pytest.approx(values["spent_24h"] + 1000)


def test_two_changes_that_contradict_each_other_get_no_score(desk, usual, payments) -> None:
    answer = desk.if_changed(payments[0], {"device_days": 30, "channel": "chip"}, usual)
    assert answer["probability"] is None
    assert answer["problem"]["text"] == "Only online payments tell the device."
    assert answer["problem"]["frees"] in ("device_days", "channel")


def test_a_curve_has_the_score_of_the_payment_at_its_own_value(desk, usual, payments) -> None:
    for values in payments:
        # Another amount or sum also means that an earlier payment was a different one, so such
        # a payment lies beside two of its curves.
        beside = {"amount"} if values["same_amount_1h"] > 1 else set()
        beside |= {"spent_24h"} if values["payments_24h"] == 1 else set()
        curves = desk.curves(values, usual)
        for name in set(FEATURES) - beside:
            value, curve = values[name], curves["details"][name]
            if name in TEXTS:
                found = curve["probability"][curve["starts"].index(value)]
            elif value is None:
                found = curve["missing"]
            else:
                low, high = curve["range"]
                if not low <= value < high:
                    continue
                found = curve["probability"][np.searchsorted(curve["starts"], value, "right") - 1]
            if found is not None:
                assert found == pytest.approx(curves["probability"], rel=0.02, abs=1e-4), name


def test_a_turn_of_a_curve_leads_to_the_level_that_it_names(desk, usual, payments) -> None:
    turns = 0
    for values in payments:
        for name, curve in desk.curves(values, usual)["details"].items():
            for turn in curve["turns"]:
                if name in TEXTS:
                    inside = [turn["value"]]
                elif name in COUNTS:
                    inside = range(int(turn["from"]), int(turn["until"]))
                else:
                    inside = [(turn["from"] + turn["until"]) / 2]
                for value in inside:
                    answer = desk.if_changed(values, {name: value}, usual)
                    assert answer["level"] == turn["level"], (name, value, values)
                    turns += 1
    assert turns > 100


@pytest.mark.parametrize(
    ("name", "start", "end", "ends", "text"),
    [
        ("payments_1h", 3, 4, "", "Only with 3"),
        ("payments_1h", 3, 6, "", "Only from 3 to 5"),
        ("payments_1h", 11, 15, "high", "From 11"),
        ("amount", 0.5, 20, "low", "Below €20.00"),
        ("amount", 20, 50, "", "Only between €20.00 and €50.00"),
        ("shop_days", 7.001, 7.002, "", None),
    ],
)
def test_a_stretch_is_said_in_words(name, start, end, ends, text) -> None:
    stretch = {"from": start, "until": end, "to_low": ends == "low", "to_high": ends == "high"}
    assert _where(name, stretch) == text


@pytest.mark.parametrize("most", [1, 2, 3])
def test_the_smallest_changes_lead_to_the_level(desk, usual, payments, most: int) -> None:
    found = 0
    for values in payments:
        own = LEVEL[level(desk.score(values)).name]
        target = list(LEVEL)[own - 1 if own else 1]
        answer = desk.smallest_changes(values, target, usual, most=most, locked=["amount"])
        for option in answer["options"]:
            changes = {one["feature"]: one["value"] for one in option["changes"]}
            assert 1 <= len(changes) <= most
            assert "amount" not in changes
            again = desk.if_changed(values, changes, usual)
            assert again["probability"] == pytest.approx(option["probability"])
            reached = LEVEL[option["level"]]
            assert reached <= LEVEL[target] if LEVEL[target] < own else reached >= LEVEL[target]
            versions = level_numbers(desk.versions.probability([again["values"]]))
            there = versions <= LEVEL[target] if LEVEL[target] < own else versions >= LEVEL[target]
            assert there.sum() == option["versions"] >= ENOUGH_VERSIONS
            found += 1
    assert found > 20 * (most > 1)


def test_a_suggestion_is_not_more_unusual_than_the_payment(desk, usual, payments) -> None:
    for values in payments:
        own = LEVEL[level(desk.score(values)).name]
        target = list(LEVEL)[own - 1 if own else 1]
        limit = max(usual.limit, float(usual.score([values])[0]))
        for option in desk.smallest_changes(values, target, usual)["options"]:
            changes = {one["feature"]: one["value"] for one in option["changes"]}
            after = desk.if_changed(values, changes, usual)["values"]
            assert float(usual.score([after])[0]) <= limit


def test_a_level_cannot_lead_to_itself(desk, payments) -> None:
    own = level(desk.score(payments[0])).name
    with pytest.raises(ValueError, match=f"already {own}"):
        desk.smallest_changes(payments[0], own, None)


def test_a_map_leaves_out_what_cannot_exist(desk, usual, payments) -> None:
    grid = desk.grid(payments[0], "payments_1h", "payments_24h", usual)
    for row, day in zip(grid["probability"], grid["up"], strict=True):
        for probability, hour in zip(row, grid["across"], strict=True):
            assert (probability is None) == (hour["value"] > day["value"])
    assert sum(grid["shares"].values()) == pytest.approx(1)


def test_every_question_has_an_answer_before_the_first_forest(desk, payments) -> None:
    values = payments[0]
    assert desk.if_changed(values, {"amount": 20}, None)["seen"] is None
    assert set(desk.curves(values, None)["details"]) == set(FEATURES)
    assert desk.grid(values, "amount", "shop_days", None)["rare"]
    own = LEVEL[level(desk.score(values)).name]
    options = desk.smallest_changes(values, list(LEVEL)[own - 1 if own else 1], None)["options"]
    assert all(one["seen"] is None for one in options)


def test_without_a_value_the_lowest_stretches_are_the_closest() -> None:
    runs = [{"from": start, "until": start + 1} for start in (1, 3, 5)]
    assert _closest(runs, None) == runs[:2]
    assert _closest(runs, 4.5) == runs[1:]


@pytest.mark.parametrize("value", [nan, -1, 1e12, True, "20", None])
def test_a_number_must_be_one(payments, value: Any) -> None:
    with pytest.raises(ValueError, match=r"Amount (cannot|must) be"):
        checked({**payments[0], "amount": value})
