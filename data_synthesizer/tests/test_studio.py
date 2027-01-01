"""The page of the bank must show each change at the step where it acts, and nowhere else."""

from typing import Any

import numpy as np
import pytest

from data_synthesizer.simulation import Simulation
from data_synthesizer.studio import AMOUNT_EDGES, cardholder, compare, picture

DAY = 60


@pytest.fixture(scope="module")
def bank() -> Simulation:
    return Simulation(cards=5_000)


@pytest.fixture(scope="module")
def calm(bank) -> dict[str, Any]:
    return picture(bank, DAY)


def test_without_changes_both_sides_are_equal(bank, calm) -> None:
    both = compare(calm, bank, {}, DAY)
    assert both["calm"] == both["changed"]
    assert both["example"]["made"] == both["example"]["sent"]


def test_the_numbers_of_a_day_agree_with_each_other(bank, calm) -> None:
    assert calm["payments"] == len(bank.payments(DAY))
    for part in ("cities", "categories", "amounts"):
        assert sum(calm[part]) == calm["payments"], part
    assert sum(calm["in_person"]) + sum(calm["online"]) == calm["payments"]
    assert len(calm["amounts"]) == len(AMOUNT_EDGES) - 1
    assert calm["reported"] == sorted(calm["reported"])
    assert 0.7 < calm["reported"][-1] < 0.9


@pytest.mark.parametrize(
    ("kind", "moved", "compared"),
    [
        ("online_shopping", lambda day: sum(day["online"]), 1.8),
        ("price_rise", lambda day: day["amount"], 1.4),
        ("travel_season", lambda day: day["abroad"], 3.0),
        ("new_customers", lambda day: day["cards"], 1.3),
        ("careful_fraudsters", lambda day: day["near_cardholder"], 2.2),
        ("remote_access", lambda day: day["known_device"], 6.0),
        ("game_credits", lambda day: day["payments"], 1.08),
        ("fraud_wave", lambda day: sum(day["schemes"]), 3.0),
        ("missing_devices", lambda day: day["without_device"], 9.0),
        ("amounts_in_cents", lambda day: 1 + day["wrong_amounts"], None),
        ("slow_reports", lambda day: day["reported"][3], 0.0),
        ("lost_reports", lambda day: day["reported"][-1], 0.3),
    ],
)
def test_a_change_moves_its_own_number(bank, calm, kind, moved, compared) -> None:
    both = compare(calm, bank, {kind: 1.0}, DAY)
    before, after = moved(both["calm"]), moved(both["changed"])
    if compared is None:
        assert (before, after > 100) == (1, True)
    else:
        assert after / before == pytest.approx(compared, rel=0.25, abs=0.05)


def test_the_example_shows_what_the_shop_got_wrong(bank, calm) -> None:
    example = compare(calm, bank, {"amounts_in_cents": 1.0}, DAY)["example"]
    assert example["sent"]["amount"] == pytest.approx(100 * example["made"]["amount"])
    example = compare(calm, bank, {"missing_devices": 1.0}, DAY)["example"]
    assert example["made"]["device_id"] is not None
    assert example["sent"]["device_id"] is None


def test_a_cardholder_has_the_payments_of_the_stream(bank) -> None:
    fraud = bank.payments(DAY)
    victim = int(fraud.card[fraud.is_fraud][0])
    person = cardholder(bank, victim, DAY, days=3)
    sent = [
        message
        for day in range(DAY - 2, DAY + 1)
        for message in bank.payments(day).messages(bank.world)
        if message["card_id"] == person["card_id"]
    ]
    assert [{**one, "scheme": None} for one in person["payments"]] == [
        {**one, "scheme": None} for one in sent
    ]
    assert any(one["scheme"] for one in person["payments"])
    assert all(0 <= hour < 24 for hour in person["usual_hours"])


def test_there_is_no_cardholder_beyond_the_last(bank) -> None:
    assert cardholder(bank, 5_000, DAY, days=3) is None


def test_who_joins_from_another_bank_can_be_looked_up(bank, calm) -> None:
    changed = compare(calm, bank, {"new_customers": 1.0}, DAY)["changed"]
    assert changed["joined"] == 1_500
    assert np.isclose(changed["cards"] - changed["joined"], 4_750, atol=60)
