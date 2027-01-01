"""Messages that Hypothesis makes up, through the blocks that read the bank's topics.

One message that raises an error would stop its stream, and the scoring with it. So these tests
state what holds for every message, and Hypothesis looks for one that breaks it: MacIver et al.
(2019), Hypothesis: A new approach to property-based testing, https://doi.org/10.21105/joss.01891
"""

import json
from datetime import datetime
from typing import Any

import orjson
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from fraud_prevention_pipeline.blocks import block
from fraud_prevention_pipeline.contracts import FIELDS, BrokenMessage

PUBLISHED_MS = 1_798_279_200_123  # 2026-12-26T10:00:00.123Z
COUNT = settings(max_examples=300, deadline=None)

# All of Unicode, with the character zero and the halves of surrogate pairs.
TEXT = st.text(st.characters(exclude_categories=()), max_size=300)
ANYTHING = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats() | TEXT,
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(TEXT, inner, max_size=3),
    max_leaves=5,
)
NAME = st.text(st.characters(exclude_categories=["Cs"], min_codepoint=1), min_size=1, max_size=200)
TIME = st.datetimes(datetime(2000, 1, 1), datetime(2026, 12, 26)).map(
    lambda time: time.isoformat(timespec="milliseconds") + "Z"
)
AMOUNT = st.floats(0, 1e9) | st.integers(0, 10**9)
CARDS = st.sampled_from(["card-00001", "card-00002", "card-00003", "card-00004", "card-00005"])

# Good values of each field. `messages` takes care of the others.
PAYMENT = {
    "payment_id": NAME,
    "event_time": TIME,
    "card_id": CARDS,
    "amount": AMOUNT,
    "merchant_id": NAME,
    "category": NAME | st.just("groceries"),
    "channel": NAME | st.just("online"),
    "device_id": st.none() | NAME,
    "city": NAME,
    "country": NAME | st.just("BE"),
    "latitude": st.floats(-90, 90),
    "longitude": st.floats(-180, 180) | st.integers(-180, 180),
}
BOT = PAYMENT | {
    "event_time": st.integers(10, 59).map(lambda minute: f"2026-03-02T12:{minute}:00.000Z"),
    "channel": st.just("online"),
    "device_id": st.just("one device"),
}
REPORT = {"payment_id": NAME, "card_id": CARDS, "amount": AMOUNT, "reported_at": TIME}


@st.composite
def messages(draw: st.DrawFn, fields: dict[str, st.SearchStrategy]) -> dict[str, Any]:
    """A message as the Kafka source hands it over. Half of them have something wrong."""
    data = {name: draw(values) for name, values in fields.items()}
    key, time = data["card_id"], PUBLISHED_MS
    match draw(st.integers(0, 9)):
        case 0 | 1 | 2:
            data[draw(st.sampled_from([*fields, "another field"]))] = draw(ANYTHING)
        case 3:
            del data[draw(st.sampled_from(list(fields)))]
        case 4:
            data = draw(ANYTHING)
        case 5:
            key, time = draw(st.none() | TEXT), draw(st.integers(0, PUBLISHED_MS))
    metadata = {"key": key, "partition": 0, "offset": draw(st.integers(0, 2**63 - 1))}
    return {"data": data, "metadata": metadata | {"time": time, "topic": "payments"}}


BATCH = st.lists(messages(PAYMENT) | messages(BOT), min_size=1, max_size=12)


def holds(contract, name: str, message: dict[str, Any]) -> bool:
    """What the schema says, and what it only says in words."""
    data = message["data"]
    if not contract(name).is_valid(data):
        return False
    try:
        orjson.dumps([data[field] for field in contract(name).schema["properties"]])
        datetime.fromisoformat(data["event_time" if name == "payment" else "reported_at"])
    except (TypeError, ValueError):  # half of a pair, or the 31st of June
        return False
    return True


@COUNT
@given(batch=BATCH)
def test_a_payment_is_scored_or_refused_and_never_stops_the_stream(contract, batch) -> None:
    results = block("card_features")(batch, state={})
    scored = block("score_payments")(results)
    alerts = block("model_alerts")(scored)
    by_device = block("payments_by_device")(scored)
    refused = block("refused_payments")(results)
    bots = block("card_testing")(
        [message["data"] for message in by_device], state={}, timers={}, fired={}, watermark=None
    )
    assert len(scored) + len(refused) == len(batch)
    good = [message for message in batch if holds(contract, "payment", message)]
    good = [one for one in good if one["metadata"]["key"] == one["data"]["card_id"]]
    good = [one for one in good if not late(one)]
    assert [one["data"]["payment_id"] for one in scored] == [
        one["data"]["payment_id"] for one in good
    ]
    for name, rows in {
        "scored-payment": scored,
        "fraud-alert": alerts + bots,
        "device-payment": by_device,
        "refused-payment": refused,
    }.items():
        orjson.dumps(rows)  # fails on a text without bytes in UTF-8
        json.dumps(rows, allow_nan=False)  # what MageML does with the output
        for row in rows:
            contract(name).validate(row["data"])


def late(message: dict[str, Any]) -> bool:
    """Whether the payment lies more than a day after its message."""
    time = datetime.fromisoformat(message["data"]["event_time"]).timestamp() * 1000
    return time > message["metadata"]["time"] + 86_400_000


@pytest.fixture(scope="module")
def database(new_bank, tmp_path_factory):
    bank = new_bank(tmp_path_factory.mktemp("bank"), "test_contracts", lambda *_: None)
    with bank.connect() as connection:
        yield connection


@settings(COUNT, max_examples=200)
@given(payments=BATCH, report=messages(REPORT))
def test_postgresql_stores_every_alert_and_report(database, payments, report) -> None:
    results = block("card_features")(payments, state={})
    scored = block("score_payments")(results, broadcast={"review_cost": 0})
    memory = {"state": {}, "timers": {}, "fired": {}, "watermark": None}
    alerts = block("model_alerts")(scored)
    online = [message["data"] for message in block("payments_by_device")(scored)]
    alerts += block("card_testing")(online, **memory)
    try:
        reports = block("check_reports")([report])
    except BrokenMessage:
        reports = []
    rows = [("alerts", message["data"]) for message in alerts]
    rows += [("fraud_reports", one) for one in reports]
    for table, row in rows:
        values = [json.dumps(one) if isinstance(one, dict) else one for one in row.values()]
        places = ", ".join(["%s"] * len(row))
        database.execute(
            f"INSERT INTO {table} ({', '.join(row)}) VALUES ({places}) ON CONFLICT DO NOTHING",
            values,
        )
    database.rollback()


@COUNT
@given(message=messages(REPORT))
@example(message={"data": None, "metadata": {"key": "card-00001"}})
def test_a_report_is_stored_or_refused(contract, message) -> None:
    if holds(contract, "fraud-report", message):
        (report,) = block("check_reports")([message])
        assert report == {name: message["data"][name] for name in REPORT}
    else:
        with pytest.raises(BrokenMessage):
            block("check_reports")([message])


def test_the_strategy_knows_every_field() -> None:
    assert set(PAYMENT) == set(FIELDS)
