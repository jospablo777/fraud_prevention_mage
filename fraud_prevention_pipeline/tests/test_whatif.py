"""Made-up payments must be payments that can exist, and their scores those of the stream."""

import json
from itertools import combinations
from pathlib import Path

import numpy as np
import pytest

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.risk import LEVELS, level, level_numbers
from fraud_prevention_pipeline.scorecard import Versions, current
from fraud_prevention_pipeline.whatif import (
    COUNTS,
    LADDERS,
    NAMES,
    RANGES,
    RULES,
    SAFER,
    WhatIf,
    different,
    follow,
)

GOLDEN = [
    {name: row[name] for name in FEATURES}
    for row in json.loads(Path(__file__).with_name("golden.json").read_text()).values()
]
LOW, MEDIUM, HIGH = range(len(LEVELS))


@pytest.fixture(scope="module")
def whatif() -> WhatIf:
    return WhatIf(current())


@pytest.fixture(scope="module")
def by_level() -> dict[int, list[dict]]:
    card = current()
    numbers = level_numbers(card.probability(card.points(GOLDEN))).tolist()
    found: dict[int, list[dict]] = {LOW: [], MEDIUM: [], HIGH: []}
    for number, payment in zip(numbers, GOLDEN, strict=True):
        found[number].append(payment)
    return found


@pytest.fixture
def abroad() -> dict:
    """The third payment of an hour, online, with a new shop, a new device and a new country."""
    return {
        "amount": 80.0,
        "times_usual_amount": 4.0,
        "spent_24h": 260.0,
        "payments_1h": 3,
        "payments_24h": 5,
        "small_payments_1h": 0,
        "same_amount_1h": 3,
        "minutes_since_last": 10.0,
        "travel_kmh": 6000.0,
        "shop_days": 0.0,
        "device_days": 0.0,
        "country_days": 0.0,
        "category_share": 0.05,
        "hour_share": 0.02,
        "history_days": 14.0,
        "channel": "online",
        "category": "electronics",
    }


def scored(payment: dict) -> float:
    card = current()
    return float(card.probability(card.points([payment]))[0])


def moved(payment: dict, **changes) -> dict:
    """What a change moves besides itself."""
    after = follow(payment, {name: [value] for name, value in changes.items()}).payment(0)
    return {
        name: after[name]
        for name in FEATURES
        if name not in changes and after[name] != payment[name]
    }


def test_the_rules_hold_for_real_payments() -> None:
    for payment in GOLDEN:
        same = follow(payment, {"amount": [payment["amount"]]})
        assert same.possible[0], f"{payment} breaks {same.problems(0)}"
        assert same.payment(0) == pytest.approx(payment, nan_ok=True)


def test_an_amount_takes_its_sums_along(abroad) -> None:
    assert moved(abroad, amount=26.0) == {
        "times_usual_amount": pytest.approx(4 * 27 / 81, abs=1e-3),
        "spent_24h": 206.0,
        "same_amount_1h": 1,
    }
    assert moved(abroad, amount=1.5)["small_payments_1h"] == 1
    assert moved(abroad, amount=80.0) == {}


def test_time_changes_the_speed_and_the_counts(abroad) -> None:
    assert moved(abroad, minutes_since_last=20) == {"travel_kmh": 3000.0}
    assert moved(abroad, minutes_since_last=120) == {
        "travel_kmh": 500.0,
        "payments_1h": 1,
        "same_amount_1h": 1,
    }
    later = moved(abroad, minutes_since_last=2880)
    assert later["payments_24h"] == later["payments_1h"] == 1
    assert later["spent_24h"] == 80


def test_a_device_belongs_to_online_payments(abroad) -> None:
    assert moved(abroad, channel="chip") == {"device_days": None}
    at_home = abroad | {"channel": "chip", "device_days": None}
    assert moved(at_home, channel="online") == {"device_days": 14.0}
    assert moved(at_home, device_days=3.0) == {"channel": "online"}


def test_the_first_payment_of_a_card_has_no_past(abroad) -> None:
    after = follow(abroad, {"minutes_since_last": [None]}).payment(0)
    assert after["travel_kmh"] is None
    assert after["history_days"] == after["shop_days"] == 0
    assert after["payments_1h"] == after["payments_24h"] == 1
    assert after["spent_24h"] == after["amount"]
    assert after["times_usual_amount"] == pytest.approx(81 / 23, abs=2e-3)


def test_what_was_set_by_hand_stays(abroad) -> None:
    after = follow(abroad, {"amount": [26.0], "times_usual_amount": [9.0]}).payment(0)
    assert (after["amount"], after["times_usual_amount"]) == (26.0, 9.0)


def test_two_changes_that_contradict_each_other_are_named(abroad) -> None:
    both = follow(abroad, {"payments_1h": [6, 2], "payments_24h": [4, 4]})
    assert both.possible.tolist() == [False, True]
    assert both.problems(0) == ["The payments of the hour are part of those of the 24 hours."]


def test_a_single_change_is_possible_unless_this_payment_forbids_it() -> None:
    """The sum of a day cannot be below this payment, nor can a small payment be no small one."""
    for payment in GOLDEN:
        least = {"spent_24h": payment["amount"], "small_payments_1h": payment["amount"] <= 2}
        for name in FEATURES:
            values = [value for value in LADDERS[name] if name not in least or value >= least[name]]
            found = follow(payment, {name: values})
            bad = np.flatnonzero(~found.possible)
            assert not len(bad), f"{name} {values[bad[0]]}: {found.problems(bad[0])}"


def test_repairs_come_to_an_end() -> None:
    """After any two changes, the rules hold or the two contradict each other."""
    rng, problems = np.random.default_rng(0), 0
    for payment in GOLDEN[::3]:
        for one, other in combinations(FEATURES, 2):
            values = [[LADDERS[name][rng.integers(len(LADDERS[name]))]] for name in (one, other)]
            found = follow(payment, {one: values[0], other: values[1]})
            again = follow(found.payment(0), {"amount": [found.payment(0)["amount"]]})
            if found.possible[0]:
                assert again.possible[0]
            problems += not found.possible[0]
    assert 0 < problems < 0.15 * len(GOLDEN[::3]) * 136


def test_effects_sum_to_the_difference(whatif, abroad) -> None:
    changes = {"amount": 20.0, "country_days": 14.0, "device_days": 7.0}
    effects = whatif.effects(abroad, changes)
    after = follow(abroad, {name: [value] for name, value in changes.items()}).payment(0)
    assert list(effects) == list(changes)
    assert sum(effects.values()) == pytest.approx(100 * (scored(after) - scored(abroad)))
    alone = whatif.effects(abroad, {"amount": 20.0})["amount"]
    only = follow(abroad, {"amount": [20.0]}).payment(0)
    assert alone == pytest.approx(100 * (scored(only) - scored(abroad)))


@pytest.mark.parametrize("history_days", [14.0, 9.0, 5.0, 2.0])
@pytest.mark.parametrize("name", RANGES)
def test_a_curve_says_what_the_scorecard_says(whatif, abroad, name, history_days) -> None:
    """Between two steps nothing may happen, so random values must agree with the curve.

    On a young card a longer time since the last payment makes the history longer, and so on.
    """
    abroad["history_days"] = history_days
    curve, high = whatif.curve(abroad, name), RANGES[name][1]
    low, rng = curve.starts[0], np.random.default_rng(1)
    values = rng.uniform(low, high, 300)
    if low > 0:
        values[150:] = np.exp(rng.uniform(np.log(low), np.log(high), 150))
    if name in COUNTS or name == "amount":
        values = np.round(values, 2 * (name == "amount"))
    expected = whatif.probability(follow(abroad, {name: values}))
    found = curve.probability[np.searchsorted(curve.starts, values, side="right") - 1]
    np.testing.assert_allclose(found, expected, atol=1e-9)


def test_a_payment_of_two_euros_lies_on_its_own_step(whatif, abroad) -> None:
    """Payments up to €2.00 are small ones. The step of the others begins between two cents."""
    payment = follow(abroad, {"amount": [2.0]}).payment(0)
    curve = whatif.curve(payment, "amount")
    place = np.searchsorted(curve.starts, 2.0, "right") - 1
    assert curve.probability[place] == pytest.approx(scored(payment))
    assert curve.starts[place + 1] == pytest.approx(2.005)


def test_the_curves_of_real_payments_are_right_at_round_amounts(whatif) -> None:
    amounts = np.array([1, 2, 2.01, 3, 5, 10, 20, 50, 100, 200, 500, 1000, 2000])
    for payment in GOLDEN:
        others = amounts[np.abs(amounts - payment["amount"]) > 0.02]
        curve = whatif.curve(payment, "amount")
        found = curve.probability[np.searchsorted(curve.starts, others, side="right") - 1]
        expected = whatif.probability(follow(payment, {"amount": others}))
        np.testing.assert_allclose(found, expected, atol=1e-3, err_msg=str(payment))


def test_a_curve_begins_at_the_lowest_value_that_can_be(whatif, by_level) -> None:
    """A payment of €200 cannot be part of €50 in 24 hours."""
    for payment in [one for payments in by_level.values() for one in payments[:30]]:
        for name in RANGES:
            starts = whatif.curve(payment, name).starts.astype(float)
            ends = np.append(starts[1:], max(starts[-1], RANGES[name][1]))
            inside = starts if name in COUNTS else np.concatenate([starts, (starts + ends) / 2])
            assert follow(payment, {name: inside}).possible.all(), (name, payment)


def test_a_curve_has_a_value_for_what_is_missing(whatif, abroad) -> None:
    hidden = scored(abroad | {"device_days": None})
    assert whatif.curve(abroad, "device_days").missing == pytest.approx(hidden)
    assert whatif.curve(abroad | {"channel": "chip"}, "device_days").missing is None
    names = whatif.curve(abroad, "category")
    assert dict(zip(names.starts, names.probability, strict=True))["electronics"] == scored(abroad)


def test_a_grid_has_the_scores_of_both_changes(whatif, abroad) -> None:
    across, up, chances, _ = whatif.grid(abroad, "amount", "channel")
    assert chances.shape == (len(up), len(across))
    after = follow(abroad, {"amount": [across[3]], "channel": [up[1]]}).payment(0)
    assert chances[1, 3] == pytest.approx(scored(after))


@pytest.mark.parametrize(("start", "target"), [(HIGH, MEDIUM), (HIGH, LOW), (MEDIUM, LOW)])
def test_the_smallest_changes_lower_the_level(whatif, by_level, start, target) -> None:
    for payment in by_level[start][:8]:
        found = whatif.smallest_changes(payment, target, most=2)
        for option in found.options:
            assert level_numbers(np.array([scored(option.payment)]))[0] <= target
            assert option.probability == pytest.approx(scored(option.payment), abs=1e-6)
            assert follow(payment, {n: [v] for n, v in option.changes.items()}).possible[0]
            for name, value in option.changes.items():
                if name not in NAMES and payment[name] is not None:
                    assert SAFER[name] * (value - payment[name]) > 0


def test_no_smaller_set_of_changes_is_enough(whatif, by_level) -> None:
    """Compared with a slow search that knows nothing but `follow`."""
    payment = by_level[HIGH][0]
    found = whatif.smallest_changes(payment, MEDIUM, most=2)
    sets = [set(option.changes) for option in found.options]
    assert all(not one < other for one in sets for other in sets)
    alone = {name for one in sets if len(one) == 1 for name in one}
    for name in FEATURES:
        now = payment[name]
        wanted = [
            value
            for value in LADDERS[name]
            if value != now
            and (name in NAMES or (now is not None and SAFER[name] * value > SAFER[name] * now))
        ]
        enough = [
            value
            for value in wanted
            if (one := follow(payment, {name: [value]})).possible[0]
            and level(scored(one.payment(0))).name != "high"
        ]
        assert (name in alone) == bool(enough), name


def test_a_search_keeps_to_its_limits(whatif, by_level) -> None:
    payment, versions = by_level[HIGH][0], Versions.load()
    free = whatif.smallest_changes(payment, MEDIUM, most=2)
    used = {name for option in free.options for name in option.changes}
    locked = sorted(used)[:3]
    rest = whatif.smallest_changes(payment, MEDIUM, most=2, locked=locked)
    assert not any(set(locked) & set(option.changes) for option in rest.options)
    firm = whatif.smallest_changes(
        payment,
        MEDIUM,
        most=3,
        holds=lambda made: (level_numbers(versions.probability(made.values)) <= MEDIUM).all(axis=1),
    )
    for option in firm.options:
        assert (level_numbers(versions.probability([option.payment])) <= MEDIUM).all()
    assert free.parts == {
        name: sum(name in option.changes for option in free.options)
        for name in FEATURES
        if any(name in option.changes for option in free.options)
    }


def test_a_higher_level_can_be_asked_for(whatif, by_level) -> None:
    for payment in by_level[LOW][:5]:
        for option in whatif.smallest_changes(payment, MEDIUM).options:
            assert scored(option.payment) >= 0.0495


def test_options_differ_from_each_other(whatif, by_level) -> None:
    for payment in by_level[HIGH][:8]:
        chosen = different(whatif.smallest_changes(payment, MEDIUM).options)
        names = [frozenset(option.changes) for option in chosen]
        assert len(names) == len(set(names)) <= 3


def test_distance_is_the_part_of_the_payments_in_between(whatif) -> None:
    near, far = (whatif.distance("amount", 20.0, other) for other in (30.0, 2000.0))
    assert 0 < near < far < 1
    assert whatif.distance("amount", 20.0, 20.0) == 0
    assert whatif.distance("channel", "chip", "online") == 1
    assert whatif.distance("device_days", None, 3.0) == 1


def test_every_rule_can_be_repaired() -> None:
    for rule in RULES:
        assert rule.text.endswith(".")
        assert rule.repairs
        assert {name for name, _ in rule.repairs} <= set(FEATURES)
