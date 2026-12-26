import json

import jsonschema
import numpy as np
import pytest

from data_synthesizer.outbox import DAMAGES, Outbox
from data_synthesizer.rhythm import day_start
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import MALFORMED, Incident, Simulation

DAY = 30


@pytest.fixture(scope="module")
def outbox(simulation) -> Outbox:
    return Outbox.of(simulation, DAY, Settings())


def test_a_day_holds_every_payment_and_report(simulation, outbox) -> None:
    assert outbox.topics.count("payments") == len(simulation.payments(DAY))
    assert outbox.topics.count("fraud-reports") == len(simulation.reports(DAY))
    assert (np.diff(outbox.times) >= 0).all()
    assert outbox.is_fraud.sum() == simulation.payments(DAY).is_fraud.sum()
    for key, value in zip(outbox.keys[:200], outbox.values[:200], strict=True):
        assert json.loads(value)["card_id"].encode() == key


@pytest.mark.parametrize("limit", [1, 7, 5_000, 10**9])
def test_batches_cover_the_day_once(outbox, limit) -> None:
    position, sent, batches = day_start(DAY) - 1, 0, 0
    while position < day_start(DAY) + 3_600_000 and batches < 3_000:
        rows, position = outbox.between(position, day_start(DAY) + 3_600_000, limit)
        assert rows.start == sent
        sent, batches = rows.stop, batches + 1
    assert sent == np.searchsorted(outbox.times, position, side="right")


def test_messages_of_one_millisecond_stay_together() -> None:
    outbox = Outbox(np.array([5, 9, 9, 9, 12]), ["t"] * 5, [b""] * 5, [b""] * 5, np.zeros(5, bool))
    assert outbox.between(0, 20, limit=2) == (slice(0, 4), 9)
    assert outbox.between(9, 20, limit=2) == (slice(4, 5), 20)


def test_malformed_messages_break_the_contract(contract) -> None:
    simulation = Simulation(cards=500)
    simulation.incidents.append(Incident(MALFORMED, day_start(DAY), attacks=100, minutes=10))
    good = {f"{number:016x}" for number in simulation.payments(DAY).number.tolist()}
    outbox = Outbox.of(simulation, DAY, Settings())
    bad = [value for value in outbox.values if b'"malformed-' in value]
    assert len(bad) == 100
    for value in bad:
        try:
            message = json.loads(value)
        except json.JSONDecodeError:
            continue
        message["payment_id"] = "0" * 16  # the rest of the message must be wrong as well
        with pytest.raises(jsonschema.ValidationError):
            contract("payment").validate(message)
    sent = {json.loads(value)["payment_id"] for value in outbox.values if value not in bad}
    assert good <= sent


def test_every_damage_is_visible(simulation, contract) -> None:
    payment = next(simulation.payments(DAY).messages(simulation.world))
    for damage in DAMAGES:
        try:
            message = json.loads(damage(payment))
        except json.JSONDecodeError:
            continue
        assert list(contract("payment").iter_errors(message))
