"""Each feature on a short story of one card."""

import copy
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from fraud_prevention_pipeline.contracts import FIELDS, BrokenMessage
from fraud_prevention_pipeline.features import FEATURES, MEMORY_DAYS, RECENT, observe

START = datetime(2026, 3, 2, 12, tzinfo=UTC)


def at(**passed: float) -> str:
    """The start of the story, some time later."""
    moment = (START + timedelta(**passed)).isoformat(timespec="milliseconds")
    return moment.replace("+00:00", "Z")


@pytest.fixture
def story(payment):
    """Plays payments of one card and returns the features of the last one."""

    def play(*steps: dict) -> dict:
        profile = features = None
        for step in steps:
            features, profile = observe(profile, payment(**step))
            profile = json.loads(json.dumps(profile))  # as MageML stores it
        return features

    return play


def test_the_first_payment_of_a_card(story) -> None:
    features = story({"amount": 22.0})
    assert tuple(features) == FEATURES
    assert features["times_usual_amount"] == pytest.approx(1.0)
    assert features["minutes_since_last"] is features["travel_kmh"] is None
    assert features["shop_days"] == features["country_days"] == features["history_days"] == 0
    assert features["device_days"] is None
    assert features["payments_1h"] == features["payments_24h"] == features["same_amount_1h"] == 1


def test_counts_look_back_an_hour_and_a_day(story) -> None:
    features = story(
        {"event_time": at(hours=-25), "amount": 500.0},
        {"event_time": at(hours=-23), "amount": 1.0},
        {"event_time": at(minutes=-61), "amount": 1.0},
        {"event_time": at(minutes=-59), "amount": 1.0},
        {"event_time": at(minutes=-5), "amount": 80.0},
        {"event_time": at(), "amount": 1.0},
    )
    assert features["payments_24h"] == 5
    assert features["payments_1h"] == 3
    assert features["small_payments_1h"] == 2
    assert features["same_amount_1h"] == 2
    assert features["spent_24h"] == 84.0
    assert features["minutes_since_last"] == 5.0


def test_the_usual_amount_is_learned(story) -> None:
    usual = [{"event_time": at(days=day), "amount": 100.0} for day in range(-20, 0)]
    assert story(*usual, {"amount": 100.0})["times_usual_amount"] == pytest.approx(1.0, abs=0.25)
    assert story(*usual, {"amount": 1000.0})["times_usual_amount"] > 9


def test_travel_compares_places_and_times(story) -> None:
    ghent = {"event_time": at()}
    tokyo = {"event_time": at(hours=2), "latitude": 35.68, "longitude": 139.69, "country": "JP"}
    features = story(ghent, tokyo)
    assert features["travel_kmh"] == pytest.approx(9_450 / 2, rel=0.01)
    assert features["country_days"] == 0
    assert story(ghent, {"event_time": at(hours=2)})["travel_kmh"] == 0


def test_a_late_payment_is_compared_with_the_newest(story) -> None:
    """It was made three hours before the others and arrives after them."""
    ghent, paris = {}, {"city": "Paris", "latitude": 48.86, "longitude": 2.35, "country": "FR"}
    late = story(ghent, {"event_time": at(minutes=5)}, {"event_time": at(hours=-3), **paris})
    assert late["travel_kmh"] == pytest.approx(262 / (3 + 5 / 60), abs=1)
    assert (late["payments_1h"], late["payments_24h"]) == (1, 3)
    ages = ("shop_days", "country_days", "history_days")
    assert [late[name] for name in ages] == [0.0, 0.0, 0.0]
    steps = ghent, {"event_time": at(hours=-3), **paris}, {"event_time": at(minutes=10)}
    after = story(*steps)
    assert (after["minutes_since_last"], after["travel_kmh"]) == (10.0, 0.0)


def test_a_relation_ages(story) -> None:
    device = {"channel": "online", "device_id": "phone"}
    first = {"event_time": at(days=-3)} | device
    features = story(first, {"event_time": at()} | device)
    assert features["device_days"] == features["shop_days"] == features["history_days"] == 3.0
    other = story(first, {"event_time": at()} | device | {"device_id": "laptop"})
    assert other["device_days"] == 0
    old = story(first | {"event_time": at(days=-90)}, device)
    assert old["device_days"] == old["history_days"] == MEMORY_DAYS


def test_habits_are_shares_of_earlier_payments(story) -> None:
    lunch = [{"event_time": at(days=day)} for day in range(-10, 0)]
    usual = story(*lunch, {"event_time": at()})
    odd = story(*lunch, {"event_time": at(hours=14), "category": "electronics"})
    assert usual["category_share"] == pytest.approx(11 / 22, abs=1e-4)
    assert usual["hour_share"] == pytest.approx(11 / 18, abs=1e-4)
    assert odd["category_share"] == pytest.approx(1 / 22, abs=1e-4)
    assert odd["hour_share"] == pytest.approx(1 / 18, abs=1e-4)


def test_a_profile_stays_small(payment) -> None:
    profile = None
    for step in range(5 * RECENT):
        fields = {"merchant_id": f"shop-{step:04d}", "device_id": f"{step:016x}"}
        _, profile = observe(profile, payment(event_time=at(seconds=step), **fields))
    assert len(json.dumps(profile)) < 5_000


# JSON has no NaN, a pattern does not know that a year has 12 months, and the contract describes
# half of a surrogate pair in words.
NAN = float("nan")
BEYOND_THE_SCHEMA = (
    {"amount": NAN},
    {"event_time": "2026-13-02T12:00:00.000Z"},
    {"city": "Gh\ud800ent"},
)


@pytest.mark.parametrize(
    "damage",
    [
        {"amount": -1},
        {"amount": "21.50"},
        {"amount": True},
        {"amount": NAN},
        {"amount": 1e10},  # no room in PostgreSQL
        {"amount": 10**400},  # no room in a float
        {"event_time": "yesterday"},
        {"event_time": "2026-03-02T12:00:00.000"},
        {"event_time": "2026-13-02T12:00:00.000Z"},
        {"event_time": "0001-01-01T00:00:00.000Z"},
        {"latitude": 123.4},
        {"longitude": None},
        {"category": None},
        {"channel": 7},
        {"merchant_id": None},
        {"device_id": 7},
        {"device_id": ""},  # would be one device for all who send no name
        {"city": "x" * 201},
        {"city": "Gh\0ent"},
        {"city": "Gh\ud800ent"},
    ],
)
def test_a_broken_payment_is_refused_and_leaves_no_trace(payment, contract, damage) -> None:
    assert damage in BEYOND_THE_SCHEMA or not contract("payment").is_valid(payment(**damage))
    _, profile = observe(None, payment())
    before = copy.deepcopy(profile)
    with pytest.raises(BrokenMessage, match=next(iter(damage))):
        observe(profile, payment(**damage))
    assert profile == before


def test_a_new_name_is_no_reason_to_refuse_a_payment(payment, contract) -> None:
    """A card keeps one count for all names that nobody knows, so its profile stays small."""
    profile, shares = None, []
    for number in range(50):
        odd = payment(category=f"goods-{number}", channel="fax")
        contract("payment").validate(odd)
        features, profile = observe(profile, odd)
        assert (features["category"], features["channel"]) == (f"goods-{number}", "fax")
        shares.append(features["category_share"])
    assert profile["categories"] == {"unknown": 50}
    assert shares == sorted(shares)


def test_a_field_nobody_asked_for_may_hold_much(payment) -> None:
    """MageML would not find the key of a deeper message, and the card would lose its past."""
    fine: Any = "text"
    for _ in range(99):  # the payment itself is the hundredth level
        fine = {"more": fine}
    observe(None, payment(extra=fine))
    with pytest.raises(BrokenMessage, match="levels"):
        observe(None, payment(extra=[fine]))


def test_a_payment_from_the_future_is_refused(payment) -> None:
    noon = datetime(2026, 3, 2, 12, tzinfo=UTC).timestamp() * 1000
    _, profile = observe(None, payment(), noon)
    before = copy.deepcopy(profile)
    with pytest.raises(BrokenMessage, match="lies in the future"):
        observe(profile, payment(), noon - 1)
    assert profile == before


@pytest.mark.parametrize("name", FIELDS)
def test_every_field_is_required(payment, name) -> None:
    broken = payment()
    del broken[name]
    with pytest.raises(BrokenMessage, match=name):
        observe(None, broken)


def test_the_check_and_the_contract_agree(payment, contract) -> None:
    schema = contract("payment").schema
    assert set(schema["required"]) == set(schema["properties"]) == set(FIELDS)
    contract("payment").validate(payment())
    observe(None, payment())
