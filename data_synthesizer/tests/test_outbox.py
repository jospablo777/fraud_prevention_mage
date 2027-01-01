import json
import tracemalloc
from dataclasses import replace

import jsonschema
import numpy as np
import pytest

from data_synthesizer.outbox import DAMAGES, Message, Outbox
from data_synthesizer.rhythm import day_start
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import MALFORMED, Incident, Simulation

DAY = 30
BEFORE, END = day_start(DAY) - 1, day_start(DAY + 1) - 1
NO_LIMIT = 10**9


@pytest.fixture(scope="module")
def outbox(simulation) -> Outbox:
    return Outbox.of(simulation, DAY, Settings())


def test_a_day_holds_every_payment_and_report(simulation, outbox) -> None:
    messages, until, fraud = outbox.batch(BEFORE, END, NO_LIMIT)
    payments, reports = simulation.payments(DAY), simulation.reports(DAY)
    sent = {"payments": [], "fraud-reports": []}
    for message in messages:
        content = json.loads(message.value)
        sent[message.topic].append(content["payment_id"])
        assert message.key == content["card_id"].encode()
    assert sent["payments"] == [f"{number:016x}" for number in payments.number.tolist()]
    assert sent["fraud-reports"] == [f"{number:016x}" for number in reports.number.tolist()]
    assert (np.diff([message.time_ms for message in messages]) >= 0).all()
    assert (len(messages), until, fraud) == (len(outbox), END, payments.is_fraud.sum())


@pytest.mark.parametrize("limit", [1, 7, 5_000, NO_LIMIT])
def test_batches_cover_a_period_once(outbox, limit) -> None:
    position, sent, fraud = BEFORE, [], 0
    end = day_start(DAY) + (1 if limit < 100 else 20) * 3_600_000
    while position < end:
        batch = outbox.batch(position, end, limit)
        assert batch.until_ms > position
        position, fraud = batch.until_ms, fraud + batch.fraud
        sent += batch.messages
    whole = outbox.batch(BEFORE, end, NO_LIMIT)
    assert (sent, position, fraud) == (whole.messages, end, whole.fraud)
    assert len(sent) > 100


def test_messages_of_one_millisecond_stay_together(outbox) -> None:
    times = np.array([5, 9, 9, 9, 12])
    few = replace(
        outbox,
        payments=replace(outbox.payments[:4], time_ms=times[[0, 1, 3, 4]]),
        reports=replace(outbox.reports[:1], time_ms=times[[2]]),
        times=times,
    )
    first = few.batch(0, 20, limit=2)
    assert [message.time_ms for message in first.messages] == [5, 9, 9, 9]
    assert first.until_ms == 9
    second = few.batch(9, 20, limit=2)
    assert [message.time_ms for message in second.messages] == [12]
    assert second.until_ms == 20


def test_a_day_waits_as_numbers(simulation) -> None:
    """Two days wait at any time. As messages, those of 60,000 cards took 108 MB."""
    simulation.payments(DAY + 1), simulation.reports(DAY + 1)  # fills the caches of the bank
    tracemalloc.start()
    try:
        outbox = Outbox.of(simulation, DAY + 1, Settings())
        size, _ = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert size / len(outbox) < 120  # bytes, a message has 300


def test_malformed_messages_break_the_contract(contract) -> None:
    simulation = Simulation(cards=500)
    simulation.incidents += [
        Incident(MALFORMED, day_start(DAY), attacks=100, minutes=10),
        Incident(MALFORMED, day_start(DAY) + 300_000, attacks=50, minutes=10),
    ]
    good = {f"{number:016x}" for number in simulation.payments(DAY).number.tolist()}
    messages = Outbox.of(simulation, DAY, Settings()).batch(BEFORE, END, NO_LIMIT).messages
    assert messages == sorted(messages, key=lambda message: message.time_ms)

    def is_bad(message: Message) -> bool:
        return b'"malformed-' in message.value

    bad = [message for message in messages if is_bad(message)]
    assert len(bad) == 150
    assert {message.topic for message in bad} == {"payments"}
    for message in bad:
        try:
            content = json.loads(message.value)
        except json.JSONDecodeError:
            continue
        content["payment_id"] = "0" * 16  # the rest of the message must be wrong as well
        with pytest.raises(jsonschema.ValidationError):
            contract("payment").validate(content)
    sent = {json.loads(message.value)["payment_id"] for message in messages if not is_bad(message)}
    assert good <= sent


def test_every_damage_is_visible(simulation, contract) -> None:
    payment = next(simulation.payments(DAY).messages(simulation.world))
    for damage in DAMAGES:
        try:
            message = json.loads(damage(payment))
        except json.JSONDecodeError:
            continue
        assert list(contract("payment").iter_errors(message))
