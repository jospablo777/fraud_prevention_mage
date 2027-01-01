"""The stream blocks on hand-made messages. The state is a dictionary, as in MageML."""

import json
from pathlib import Path
from random import Random

import pytest
import yaml

from fraud_prevention_pipeline.blocks import block

PIPELINE = Path(__file__).resolve().parents[1]
NOW = 1_800_000_000_000  # the time of the engine in milliseconds


def data(messages: list[dict]) -> list[dict]:
    """What the sink writes, after a look at the key."""
    for message in messages:
        assert message["metadata"]["key"] in (
            message["data"]["card_id"],
            message["data"]["device_id"],
        )
    return [message["data"] for message in messages]


@pytest.fixture
def featured(message):
    """Payments through `card_features`, with a state that lasts for the test."""
    state = {}
    return lambda *payments: block("card_features")(
        [message(payment, payment["card_id"]) for payment in payments], state=state
    )


def test_a_payment_becomes_what_the_contract_describes(featured, payment, contract) -> None:
    online = {"channel": "online", "device_id": "phone"}
    scored = data(block("score_payments")(featured(payment(), payment(**online))))
    assert len(scored) == 2
    for row in scored:
        contract("scored-payment").validate(row)
        assert set(row) == set(contract("scored-payment").schema["properties"])
        assert row["is_alert"] == (row["expected_loss"] > row["review_cost"])


def test_the_state_carries_from_batch_to_batch(featured, payment) -> None:
    featured(payment(), payment())
    assert featured(payment())[0]["payments_1h"] == 3
    assert featured(payment(card_id="card-00002"))[0]["payments_1h"] == 1


@pytest.mark.parametrize(
    ("payload", "key", "reason"),
    [
        ("not JSON at a", "card-00001", "Not a JSON object"),
        ([1, 2], "card-00001", "Not a JSON object"),
        (None, "card-00001", "Not a JSON object"),
        ({"amount": 3}, "card-00001", "not the card"),
        ({"card_id": "card-00001", "amount": 3}, "card-00001", "payment_id"),
        ({"card_id": "card-00001"}, None, "not the card"),
        ({"card_id": None}, None, "not the card"),
    ],
)
def test_a_bad_message_is_refused_with_its_reason(
    message, payment, contract, payload, key, reason
) -> None:
    state = {}
    batch = [message(payment()), message(payload, key), message(payment())]
    results = block("card_features")(batch, state=state)
    (refused,) = block("refused_payments")(results)
    assert refused["metadata"]["key"] == key
    assert reason in refused["data"]["reason"]
    assert refused["data"]["offset"] == batch[1]["metadata"]["offset"]
    contract("refused-payment").validate(refused["data"])
    assert len(block("score_payments")(results)) == 2
    assert set(state) == {"card-00001"}


def nested(levels: int) -> list:
    """Lists in a list. The engine takes more levels than `json.dumps` writes again."""
    data = []
    for _ in range(levels):
        data = [data]
    return data


@pytest.mark.parametrize(
    ("payload", "key"),
    [
        ("not JSON " * 200_000, "card-00001"),
        ({"city": "x" * 2_000_000}, "k" * 1_000_000),
        ("half of a pair: \ud800", "card-00001"),
        (nested(100_000), "card-00001"),
    ],
    ids=["long text", "long city and key", "no UTF-8", "deep"],
)
def test_a_refusal_fits_into_a_message_whatever_it_refuses(message, contract, payload, key) -> None:
    results = block("card_features")([message(payload, key)], state={})
    (refused,) = block("refused_payments")(results)
    contract("refused-payment").validate(refused["data"])
    assert len(json.dumps(refused, ensure_ascii=False).encode()) < 10_000


def test_a_payment_may_be_a_day_later_than_its_message(message, payment) -> None:
    """The messages of the tests are from 2026-12-26T10:00."""
    times = [f"2026-12-27T{time}:00.000Z" for time in ("09:59", "10:01")]
    batch = [message(payment(event_time=time)) for time in times]
    near, far = block("card_features")(batch, state={})
    assert near["event_time"] == times[0]
    assert far["refused"] == f"event_time {times[1]} lies in the future"


def test_an_error_in_the_code_is_no_refusal(message, payment) -> None:
    """It has to stop the stream. As a refusal it would drop good payments unnoticed."""
    with pytest.raises(json.JSONDecodeError):
        block("card_features")([message(payment())], state={"card-00001": "a damaged profile"})


def test_fields_nobody_asked_for_stay_out(featured, payment) -> None:
    results = featured(payment(refused="no", note="hello", fraud_probability=0.0))
    assert block("refused_payments")(results) == []
    assert "note" not in data(block("score_payments")(results))[0]


def test_an_empty_batch_is_fine() -> None:
    for name in ("score_payments", "model_alerts", "payments_by_device", "refused_payments"):
        assert block(name)([]) == []


def test_the_review_cost_can_change_while_the_stream_runs(featured, payment) -> None:
    payments = featured(payment(amount=10.0))
    low = data(block("score_payments")(payments, broadcast={"review_cost": 1e-9}))
    high = data(block("score_payments")(payments, broadcast={"review_cost": 1e9}))
    assert (low[0]["is_alert"], high[0]["is_alert"]) == (True, False)
    assert low[0]["review_cost"] == 1e-9


def test_an_alert_explains_itself(featured, payment, contract) -> None:
    scored = block("score_payments")(
        featured(payment(), payment(channel="online", device_id="phone")),
        broadcast={"review_cost": 1e-9},
    )
    alerts = data(block("model_alerts")(scored))
    assert len(alerts) == 2
    for alert, row in zip(alerts, data(scored), strict=True):
        contract("fraud-alert").validate(alert)
        evidence = json.loads(json.dumps(alert["evidence"]))
        log_odds = evidence["base"] + sum(evidence["points"].values())
        assert 1 / (1 + 2.718281828**-log_odds) == pytest.approx(row["fraud_probability"], rel=0.05)
        assert set(evidence["points"]) == set(evidence["values"])
        assert len(alert["reasons"].split("; ")) == 3
    quiet = block("score_payments")(featured(payment()), broadcast={"review_cost": 1e9})
    assert block("model_alerts")(quiet) == []


def test_online_payments_go_on_by_device(featured, payment, contract) -> None:
    online = {"channel": "online", "device_id": "phone"}
    scored = block("score_payments")(featured(payment(), payment(**online)))
    sent = block("payments_by_device")(scored)
    assert [message["metadata"]["key"] for message in sent] == ["phone"]
    contract("device-payment").validate(data(sent)[0])


@pytest.fixture
def testing(payment):
    """Payments of one device through `card_testing`, given as (minute, card)."""
    state, timers = {}, {}

    def play(*steps: tuple[int, int], fired: tuple[str, ...] = ()) -> list[dict]:
        payments = [
            payment(
                event_time=f"2026-03-02T{12 + minute // 60}:{minute % 60:02d}:00.000Z",
                card_id=f"card-{card:05d}",
                device_id="bot",
                channel="online",
                fraud_probability=0.01,
                expected_loss=0.2,
                model_version="2.0.0",
            )
            for minute, card in steps
        ]
        for row in payments:
            del row["latitude"], row["longitude"]
        return data(
            block("card_testing")(
                payments,
                state=state,
                timers=timers,
                fired={one: timers.pop(one) for one in fired},
                watermark=NOW,
            )
        )

    play.state, play.timers = state, timers
    return play


def test_the_fourth_card_raises_an_alert_for_all_four(testing, contract) -> None:
    assert testing((0, 1), (1, 2), (2, 3), (3, 3)) == []
    alerts = testing((4, 4))
    assert [alert["card_id"] for alert in alerts] == [f"card-0000{n}" for n in (1, 2, 3, 3, 4)]
    for alert in alerts:
        contract("fraud-alert").validate(alert)
        assert alert["evidence"] == {
            "device_id": "bot",
            "cards": 4,
            "payments": 5,
            "first_at": "2026-03-02T12:00:00.000Z",
        }
    assert [alert["card_id"] for alert in testing((5, 5))] == ["card-00005"]


@pytest.mark.parametrize("batches", [1, 5])
def test_the_order_of_arrival_does_not_matter(payment, batches) -> None:
    """The payments of one device come from several partitions."""
    minutes = [(0, 1), (20, 2), (50, 3), (58, 4), (90, 5), (240, 6), (250, 7), (251, 7), (1200, 8)]
    payments = [
        payment(
            event_time=f"2026-03-02T{minute // 60:02d}:{minute % 60:02d}:00.000Z",
            card_id=f"card-{card:05d}",
            device_id="bot",
        )
        for minute, card in minutes
    ]
    random = Random(0)
    for _ in range(50):
        random.shuffle(payments)
        state, timers, alerts = {}, {}, []
        for number in range(batches):
            batch = payments[number::batches]
            memory = {"state": state, "timers": timers, "fired": {}, "watermark": NOW}
            found = block("card_testing")(batch, **memory)
            alerts += data(found)
        # Card 5 pays at minute 90, and the hour before it holds three cards only.
        assert sorted(alert["card_id"] for alert in alerts) == [
            f"card-0000{card}" for card in (1, 2, 3, 4)
        ]


def test_many_payments_of_few_cards_are_fine(testing) -> None:
    assert testing(*((minute, minute % 3) for minute in range(50))) == []


def test_cards_an_hour_apart_do_not_add_up(testing) -> None:
    assert testing((0, 1), (30, 2), (61, 3), (95, 4)) == []


def test_a_quiet_device_is_forgotten(testing) -> None:
    testing((0, 1))
    assert set(testing.state) == {"bot"}
    assert testing.timers == {"bot": NOW + 7 * 24 * 3_600_000}
    testing(fired=("bot",))
    assert (testing.state, testing.timers) == ({}, {})


def test_no_date_in_a_payment_moves_the_timers(payment) -> None:
    """The engine makes all timers due if one payment of the year 2031 moves their clock."""
    source = PIPELINE / "data_loaders/device_payments.yaml"
    assert "event_time" not in yaml.safe_load(source.read_text())
    timers = {}
    batch = [
        payment(event_time=f"{year}-03-02T12:00:00.000Z", device_id=f"phone of {year}")
        for year in (2026, 2031)
    ]
    block("card_testing")(batch, state={}, timers=timers, fired={}, watermark=NOW)
    assert len(timers) == 2
    assert len(set(timers.values())) == 1


def test_the_memory_of_version_2_0_does_not_stop_the_stream(testing) -> None:
    """It held lists. Their timers are due at the first start of this version."""
    testing.state["bot"] = [{"at": 0, "alerted": False, "payment": {}}]
    assert testing((0, 1), (1, 2), (2, 3)) == []
    assert len(testing((3, 4))) == 4
