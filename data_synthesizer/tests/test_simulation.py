"""What every simulated day must hold, and how close it comes to the measured payments."""

import json
from hashlib import sha256

import numpy as np
import pytest

from data_synthesizer.attacks import CARD_TESTING, REMOTE_ACCESS, SCHEMES, STOLEN_CARD
from data_synthesizer.calibration import load
from data_synthesizer.payments import GENUINE, ONLINE, Payments
from data_synthesizer.reports import LONGEST_DAYS, NEVER, NEVER_IF_TINY, Reports
from data_synthesizer.rhythm import DAY_MS, day_start
from data_synthesizer.simulation import Incident, Simulation

DAYS = range(20, 40)


@pytest.fixture(scope="module")
def days(simulation: Simulation) -> list[Payments]:
    return [simulation.payments(day) for day in DAYS]


@pytest.fixture(scope="module")
def payments(days: list[Payments]) -> Payments:
    return Payments.concat(days)


def same(one, other) -> bool:
    return all(
        np.array_equal(getattr(one, name), getattr(other, name)) for name in type(one).__slots__
    )


def test_messages_follow_the_contracts(simulation, contract) -> None:
    payments, reports = simulation.payments(25), simulation.reports(25)
    sample = Payments.concat([payments[:500], payments[payments.is_fraud]])
    for message in sample.messages(simulation.world):
        contract("payment").validate(message)
    assert len(reports) > 0
    for message in reports.messages():
        contract("fraud-report").validate(message)


def test_a_day_is_the_same_however_it_is_reached(simulation, days) -> None:
    alone = Simulation()
    assert same(alone.payments(39), days[39 - DAYS.start])
    assert same(alone.reports(30), simulation.reports(30))
    assert not np.intersect1d(Simulation(seed=2).payments(39).number, days[-1].number).size


def test_the_documentation_shows_this_bank(simulation) -> None:
    """The tutorials name single payments, and most pages have numbers of this bank.

    A new minor version of NumPy may draw other numbers from the same seed: NumPy Developers
    (2026), Compatibility policy, https://numpy.org/doc/stable/reference/random/compatibility.html
    """
    payments = simulation.payments(54)
    digest = sha256()
    for message in payments.messages(simulation.world):
        digest.update(json.dumps(message, sort_keys=True).encode())
    assert digest.hexdigest()[:16] == "19bc5c97e53cd1c4", "docs/tutorials show another bank"


def test_days_meet_without_a_gap(days, payments) -> None:
    for day, rows in zip(DAYS, days, strict=True):
        assert rows.time_ms[0] >= day_start(day)
        assert rows.time_ms[-1] < day_start(day + 1)
    assert (np.diff(payments.time_ms) >= 0).all()
    assert len(np.unique(payments.number)) == len(payments)


def test_fraud_has_the_measured_share(payments) -> None:
    assert payments.is_fraud.mean() == pytest.approx(load().fraud_share, rel=0.15)


def test_genuine_amounts_follow_the_measured_ones(payments) -> None:
    ranks = np.linspace(0.05, 0.95, 19)
    measured = np.quantile(load().amounts_cents, ranks)
    simulated = np.quantile(payments.cents[~payments.is_fraud], ranks)
    assert np.log1p(simulated) == pytest.approx(np.log1p(measured), abs=0.05)


def test_payments_follow_the_measured_rhythm(payments) -> None:
    times = payments.time_ms[~payments.is_fraud]
    quarters = np.bincount(times % DAY_MS // 900_000, minlength=96)
    measured = load().rhythm
    assert quarters / quarters.mean() == pytest.approx(measured, abs=0.12)


def test_attacks_start_at_the_measured_hours_of_fraud() -> None:
    """Also when a third of the fraudsters wait for the cardholder's usual hour."""
    bank = Simulation(seed=5, cards=20_000, fraud_share=0.25)
    fraud = Payments.concat([bank.payments(day) for day in range(4)])
    fraud = fraud[fraud.is_fraud].in_order()
    _, first = np.unique(fraud.attack, return_index=True)
    begins = fraud[first].time_ms // 3_600_000 % 24
    measured = load().fraud_rhythm.reshape(24, 4).mean(axis=1)
    found = np.bincount(begins, minlength=24) / len(first) * 24
    assert np.corrcoef(found, measured)[0, 1] > 0.95
    assert np.abs(found - measured).max() < 0.15


def test_cards_rarely_travel_faster_than_a_plane(simulation, payments) -> None:
    """A payment in a shop shows where the cardholder is."""
    rows = payments[~payments.is_fraud & (payments.channel != ONLINE)]
    rows = rows[np.lexsort((rows.time_ms, rows.card))]
    cities = simulation.world.cities
    step = rows.card[1:] == rows.card[:-1]
    moved = step & (rows.city[1:] != rows.city[:-1])
    north = np.radians(cities.latitude[rows.city])
    east = np.radians(cities.longitude[rows.city])
    cosine = np.sin(north[1:]) * np.sin(north[:-1]) + np.cos(north[1:]) * np.cos(
        north[:-1]
    ) * np.cos(np.diff(east))
    km = 6371 * np.arccos(np.clip(cosine, -1, 1))
    hours = np.maximum(np.diff(rows.time_ms) / 3_600_000, 1 / 60)
    assert (moved & (km / hours > 900)).sum() / step.sum() < 0.002


def test_one_device_tries_many_cards(payments) -> None:
    tests = payments[payments.scheme == CARD_TESTING]
    devices, bot = np.unique(tests.device, return_inverse=True)
    cards = np.array([len(np.unique(tests.card[bot == n])) for n in range(len(devices))])
    assert np.median(cards) >= 4


def test_schemes_keep_their_story(payments) -> None:
    fraud = payments[payments.is_fraud]
    assert set(np.unique(fraud.scheme)) == set(range(len(SCHEMES))) - {REMOTE_ACCESS}
    online = np.array([scheme.online for scheme in SCHEMES])[fraud.scheme]
    assert np.array_equal(fraud.channel == ONLINE, online)
    assert (fraud.cents[fraud.scheme == STOLEN_CARD] <= 5_000).all()
    assert (fraud.device[~online] == 0).all()


def test_reports_come_later_and_not_always(simulation) -> None:
    begin = 20
    fraud = Payments.concat([simulation.payments(day) for day in range(begin, begin + 10)])
    fraud = fraud[fraud.is_fraud]
    told = Reports.concat(
        [simulation.reports(day) for day in range(begin, begin + 12 + LONGEST_DAYS)]
    )
    _, paid, reported = np.intersect1d(fraud.number, told.number, return_indices=True)
    assert (told.time_ms[reported] > fraud.time_ms[paid]).all()
    assert 1 - NEVER_IF_TINY < len(paid) / len(fraud) < 1
    calls = {}
    for attack, time in zip(fraud.attack[paid].tolist(), told.time_ms[reported], strict=True):
        assert calls.setdefault(attack, time) == time  # one call per attack
    assert 1 - NEVER_IF_TINY < len(calls) / len(np.unique(fraud.attack)) < 1 - NEVER / 2


def test_an_incident_leaves_the_past_alone(days) -> None:
    simulation, start = Simulation(), day_start(39) + 6 * 3_600_000
    simulation.incidents.append(Incident("remote_access", start, attacks=50, minutes=60))
    before, after = days[39 - DAYS.start], simulation.payments(39)
    assert same(before[before.time_ms <= start], after[after.time_ms <= start])
    added = after[after.scheme == REMOTE_ACCESS]
    assert len(np.unique(added.attack)) == 50
    assert np.isin(before.number, after.number).all()
    assert len(after) == len(before) + len(added)
    assert np.isin(
        added.number,
        Reports.concat([simulation.reports(day) for day in range(39, 90)]).number,
    ).any()


def test_the_hundredth_incident_has_payments_of_its_own() -> None:
    simulation, noon = Simulation(cards=1_000), day_start(39) + 8 * 3_600_000
    simulation.incidents += [Incident("number_leak", noon, attacks=1, minutes=60)] * 205
    both = Payments.concat([simulation.payments(39), simulation.payments(40)])
    assert len(np.unique(both.number)) == len(both)
    assert len(np.unique(both.attack[both.scheme != GENUINE])) >= 205


def test_new_cards_start_to_pay_on_their_first_day(simulation, payments) -> None:
    opened = simulation.world.cardholders.opened
    day = (payments.time_ms - day_start(0)) // DAY_MS
    assert (day >= opened[payments.card]).all()
    assert (payments.scheme[day < opened[payments.card] + 1] == GENUINE).any()
