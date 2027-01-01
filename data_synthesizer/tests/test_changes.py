"""Every change must act from its first day on, do what its name says, and nothing else."""

from dataclasses import astuple, fields, replace

import numpy as np
import pytest

from data_synthesizer.attacks import CARD_TESTING, REMOTE_ACCESS
from data_synthesizer.changes import (
    BROKEN_DATA,
    CALM,
    FAMILIES,
    KINDS,
    LABEL_TROUBLE,
    NAMES,
    Change,
    Levels,
)
from data_synthesizer.payments import NO_DEVICE, ONLINE, Payments
from data_synthesizer.reports import LONGEST_DAYS, Reports
from data_synthesizer.rhythm import DAY_MS, day_start
from data_synthesizer.simulation import Simulation

CARDS, START = 4_000, 30
DAYS = range(START, START + 4)


def bank(*changes: Change) -> Simulation:
    return Simulation(cards=CARDS, changes=list(changes))


def paid(simulation: Simulation, days=DAYS) -> Payments:
    return Payments.concat([simulation.payments(day) for day in days])


def same(one, other, *but: str) -> bool:
    names = [name for name in type(one).__slots__ if name not in but]
    return all(np.array_equal(getattr(one, name), getattr(other, name)) for name in names)


@pytest.fixture(scope="module")
def calm() -> Payments:
    return paid(bank())


@pytest.fixture(scope="module")
def changed() -> dict[str, Payments]:
    """The first four days with each kind of change at full strength."""
    return {name: paid(bank(Change(name, START))) for name in NAMES}


def test_the_catalogue_is_complete() -> None:
    assert tuple(field.name for field in fields(Levels)) == NAMES
    assert {kind.family for kind in KINDS} == set(FAMILIES)
    assert all(kind.title and kind.story for kind in KINDS)


@pytest.mark.parametrize(
    ("change", "levels"),
    [
        (Change("price_rise", 5), [0, 1, 1, 1, 1, 1, 1]),
        (Change("price_rise", 5, 0.5), [0, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5]),
        (Change("price_rise", 5, 1, "gradual", 4), [0, 0.25, 0.5, 0.75, 1, 1, 1]),
        (Change("price_rise", 5, 1, "temporary", 2), [0, 1, 1, 0, 0, 0, 0]),
        (Change("price_rise", 5, 1, "recurring", 2), [0, 1, 1, 0, 0, 1, 1]),
        (Change("price_rise", 5, end_day=7), [0, 1, 1, 0, 0, 0, 0]),
    ],
)
def test_a_shape_gives_the_level_of_each_day(change, levels) -> None:
    assert [change.level(day) for day in range(4, 11)] == pytest.approx(levels)


def test_the_stronger_of_two_changes_counts() -> None:
    changes = [Change("price_rise", 1, 0.3), Change("price_rise", 2, 0.6), Change("fraud_wave", 9)]
    assert Levels.on(0, changes) == CALM
    assert Levels.on(1, changes) == Levels(price_rise=0.3)
    assert Levels.on(2, changes) == Levels(price_rise=0.6)


@pytest.mark.parametrize("name", NAMES)
def test_a_change_leaves_the_days_before_it_alone(name) -> None:
    before, after = bank(), bank(Change(name, START))
    assert same(after.payments(START - 1), before.payments(START - 1))
    assert same(after.reports(START - 1), before.reports(START - 1))


@pytest.mark.parametrize("kind", KINDS, ids=lambda kind: kind.name)
def test_messages_keep_the_contract(kind, changed, contract) -> None:
    """Also those of broken data: a wrong value of the right type passes every check of form."""
    rows = changed[kind.name]
    assert len(np.unique(rows.number)) == len(rows)
    simulation = bank(Change(kind.name, START))
    sample = Payments.concat([rows[:200], rows[rows.is_fraud][:50], rows[-200:]])
    for message in sample.messages(simulation.world):
        contract("payment").validate(message)
    for message in simulation.reports(START + 1).messages():
        contract("fraud-report").validate(message)


@pytest.mark.parametrize("kind", KINDS, ids=lambda kind: kind.name)
def test_only_label_trouble_leaves_the_payments_as_they_were(kind, calm, changed) -> None:
    assert same(changed[kind.name], calm) == (kind.family == LABEL_TROUBLE)


def test_two_runs_with_the_same_changes_give_the_same_bank() -> None:
    changes = [Change(name, START + number % 3, 0.6) for number, name in enumerate(NAMES)]
    one, other = bank(*changes), bank(*changes)
    assert same(one.payments(START + 3), other.payments(START + 3))
    assert same(one.reports(START + 3), other.reports(START + 3))
    assert len(np.unique(one.payments(START + 3).number)) == len(one.payments(START + 3))


def test_shopping_moves_online(calm, changed) -> None:
    before, after = ((rows.channel == ONLINE).mean() for rows in (calm, changed["online_shopping"]))
    assert after == pytest.approx(before + (1 - before) / 2, abs=0.03)
    assert len(changed["online_shopping"]) == pytest.approx(len(calm), rel=0.01)


def test_prices_rise_for_genuine_payments(calm, changed) -> None:
    rows = changed["price_rise"]
    assert same(rows, calm, "cents", "channel")
    assert np.array_equal(rows.cents[calm.is_fraud], calm.cents[calm.is_fraud])
    # Somebody who went out on the evening before still pays the old prices after 04:00.
    later = ~calm.is_fraud & (calm.time_ms >= day_start(START + 1))
    assert np.abs(rows.cents[later] - 1.4 * calm.cents[later]).max() <= 0.51


def test_more_cardholders_travel_in_the_season(calm, changed) -> None:
    world = bank().world
    country, home = world.cities.country, world.cardholders.home

    def share_abroad(rows: Payments) -> float:
        rows = rows[~rows.is_fraud]
        return (country[rows.city] != country[home[rows.card]]).mean()

    assert 2 < share_abroad(changed["travel_season"]) / share_abroad(calm) < 5


def test_new_customers_have_cards_of_their_own(calm, changed) -> None:
    rows = changed["new_customers"]
    new = rows.card >= CARDS
    assert same(rows[~new], calm)
    assert new.sum() / len(calm) == pytest.approx(0.3, abs=0.05)
    assert rows[new].is_fraud.any()
    assert not np.intersect1d(rows.attack[new & rows.is_fraud], calm.attack).size


def test_new_customers_arrive_little_by_little() -> None:
    simulation = bank(Change("new_customers", START, 0.5, "gradual", 10))
    cards = [
        len(np.unique(rows.card[rows.card >= CARDS]))
        for rows in map(simulation.payments, (START, START + 4, START + 9, START + 30))
    ]
    assert 0 < cards[0] < cards[1] < cards[2]
    assert cards[3] == pytest.approx(cards[2], rel=0.15)


def test_careful_fraudsters_use_known_places(calm, changed) -> None:
    """The same cards are attacked as often as before."""
    before, after = calm[calm.is_fraud], changed["careful_fraudsters"]
    after = after[after.is_fraud]
    assert len(after) == pytest.approx(len(before), rel=0.1)
    home = bank().world.cardholders.home
    near = [(rows.city == home[rows.card]).mean() for rows in (before, after)]
    assert near[1] > near[0] + 0.2


def test_the_new_scheme_replaces_others(calm, changed) -> None:
    rows = changed["remote_access"]
    assert not (calm.scheme == REMOTE_ACCESS).any()
    assert same(rows[~rows.is_fraud], calm[~calm.is_fraud])
    attacks = [np.unique(one.attack[one.is_fraud]) for one in (calm, rows)]
    assert len(attacks[1]) == pytest.approx(len(attacks[0]), rel=0.1)
    other = rows.is_fraud & (rows.scheme != CARD_TESTING)
    taken = len(np.unique(rows.attack[rows.scheme == REMOTE_ACCESS]))
    assert taken / len(np.unique(rows.attack[other])) == pytest.approx(0.7, abs=0.15)


def test_players_pay_small_amounts_in_a_row(calm, changed) -> None:
    rows = changed["game_credits"]
    added = rows[~np.isin(rows.number, calm.number)]
    assert not added.is_fraud.any()
    assert same(rows[np.isin(rows.number, calm.number)], calm)
    assert set(np.unique(added.cents)) <= {99, 199, 499}
    assert (added.channel == ONLINE).all()
    assert (added.device != NO_DEVICE).all()
    _, times = np.unique(added.card, return_counts=True)
    assert 4 < times.mean() < 12


def test_a_wave_triples_the_attacks(calm, changed) -> None:
    rows = changed["fraud_wave"]
    assert same(rows[~rows.is_fraud], calm[~calm.is_fraud])
    attacks = [len(np.unique(one.attack[one.is_fraud])) for one in (calm, rows)]
    assert attacks[1] / attacks[0] == pytest.approx(3, rel=0.35)
    assert not (rows.scheme == REMOTE_ACCESS).any()


def test_broken_shops_are_broken_for_all_their_payments(calm, changed) -> None:
    lost = changed["missing_devices"]
    assert same(lost, calm, "device")
    online = calm.channel == ONLINE
    shops = np.unique(calm.merchant[online])
    silent = [
        (lost.device[online & (calm.merchant == shop)] == NO_DEVICE).all() for shop in shops[:300]
    ]
    assert np.mean(silent) == pytest.approx(0.8, abs=0.12)

    cents = changed["amounts_in_cents"]
    assert same(cents, calm, "cents")
    paid = calm.cents > 0  # a few payments of 0.00 check whether a card works
    ratio, shop = cents.cents[paid] / calm.cents[paid], calm.merchant[paid]
    assert set(np.unique(ratio)) == {1.0, 100.0}
    wrong, right = np.unique(shop[ratio > 1]), np.unique(shop[ratio == 1])
    assert not np.intersect1d(wrong, right).size
    assert len(wrong) / (len(wrong) + len(right)) == pytest.approx(0.1, abs=0.04)


def test_a_report_keeps_the_true_amount() -> None:
    """The cardholder reads it on the statement. The kinds of broken data change messages only."""
    simulation, calm = bank(Change("amounts_in_cents", START)), bank()
    assert same(simulation.reports(START + 5), calm.reports(START + 5))
    assert {kind.name for kind in KINDS if kind.family == BROKEN_DATA} == {
        "amounts_in_cents",
        "missing_devices",
    }


@pytest.fixture(scope="module")
def told() -> dict[str, tuple[np.ndarray, np.ndarray]]:
    """The fraud of ten days, and after how many days somebody reported it (never: infinity)."""
    found = {}
    for name in ("calm", "slow_reports", "lost_reports"):
        simulation = bank(*[Change(name, START)] * (name != "calm"))
        fraud = paid(simulation, range(START, START + 10))
        fraud = fraud[fraud.is_fraud]
        reports = Reports.concat(
            [simulation.reports(day) for day in range(START, START + 12 + LONGEST_DAYS)]
        )
        delay = np.full(len(fraud), np.inf)
        _, payment, report = np.intersect1d(fraud.number, reports.number, return_indices=True)
        delay[payment] = (reports.time_ms[report] - fraud.time_ms[payment]) / DAY_MS
        found[name] = fraud.number, delay
    return found


def test_slow_reports_all_arrive_in_the_end(told) -> None:
    number, delay = told["calm"]
    late_number, late = told["slow_reports"]
    assert np.array_equal(number, late_number)
    assert np.array_equal(np.isfinite(delay), np.isfinite(late))
    known = np.isfinite(delay)
    assert (late[known] >= delay[known]).all()
    assert np.median(delay[known]) < 1
    assert 7 < np.median(late[known]) < 14
    assert late[known].max() <= LONGEST_DAYS + 2


def test_most_lost_reports_never_arrive(told) -> None:
    _, delay = told["calm"]
    _, lost = told["lost_reports"]
    assert np.isfinite(lost).mean() == pytest.approx(0.3 * np.isfinite(delay).mean(), abs=0.1)
    known = np.isfinite(lost)
    assert np.array_equal(lost[known], delay[known])


def test_a_repair_brings_the_old_bank_back() -> None:
    simulation, calm = bank(Change("missing_devices", START, end_day=START + 2)), bank()
    assert not same(simulation.payments(START + 1), calm.payments(START + 1))
    assert same(simulation.payments(START + 2), calm.payments(START + 2))


@pytest.mark.parametrize("end_day", [START - 1, START])
@pytest.mark.parametrize("name", NAMES)
def test_a_change_that_was_called_off_never_happens(name, end_day) -> None:
    change = Change(name, START, end_day=end_day)
    assert change.called_off
    assert not Change(name, START, end_day=START + 1).called_off
    cancelled, calm = bank(change), bank()
    assert same(cancelled.payments(START + 1), calm.payments(START + 1))
    assert same(cancelled.reports(START + 1), calm.reports(START + 1))


@pytest.mark.parametrize("name", NAMES)
def test_an_end_leaves_the_days_before_it_alone(name) -> None:
    """Those days are sent. The change was still growing when somebody ended it."""
    growing = bank(Change(name, START, shape="gradual", days=14))
    ended = bank(Change(name, START, shape="gradual", days=14, end_day=START + 3))
    for day in (START, START + 2):
        assert same(ended.payments(day), growing.payments(day))
        assert same(ended.reports(day), growing.reports(day))


@pytest.mark.parametrize("cards", [100, 1_000])
@pytest.mark.parametrize("seed", [1, 14, 37])
def test_a_bank_may_join_without_a_customer(seed, cards) -> None:
    """With so few of them, chance decides if one comes at all. None does for 14 and 37."""
    simulation = Simulation(seed, cards=cards, changes=[Change("new_customers", START, 1e-4)])
    cards_of_others = simulation.payments(START).card >= cards
    assert cards_of_others.any() == (seed == 1)


def test_plans_give_nobody_else_s_people_to_a_bank_that_has_joined() -> None:
    here = Change("new_customers", START)
    plan = Change("new_customers", START + 9)
    alone = bank(here).payments(START + 2)
    for changes in (
        [plan, here],
        [replace(plan, end_day=START + 1), here],
        [Change("price_rise", START + 9), here],
    ):
        assert same(bank(*changes).payments(START + 2), alone)
    both = bank(plan, here).payments(START + 10)
    assert len(np.unique(both.number)) == len(both)
    assert len(np.unique(both.card // CARDS)) == 3


def test_levels_are_cheap_to_compare() -> None:
    """They are a part of the key of every cached day."""
    assert hash(Levels.on(3, [])) == hash(CALM)
    assert len(astuple(CALM)) == len(KINDS)
