import asyncio

import httpx
import pytest
from conftest import MemoryPublisher

from data_synthesizer.api import create_app


@pytest.fixture
def publisher() -> MemoryPublisher:
    return MemoryPublisher()


@pytest.fixture
async def client(settings, publisher):
    settings.auto_start, settings.history_days, settings.speed = False, 0, 5_000
    app = create_app(settings, publisher)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://test") as client,
    ):
        yield client


async def test_start_and_stop(client) -> None:
    status = (await client.get("/status")).json()
    assert status["running"] is False
    assert status["simulated_time"] == "2026-03-02T04:00:00.000Z"
    assert (await client.post("/start")).json()["running"] is True
    await asyncio.sleep(0.4)
    assert (await client.get("/status")).json()["payments"] > 0
    stopped = (await client.post("/stop")).json()
    assert stopped["running"] is False
    await asyncio.sleep(0.2)
    assert (await client.get("/status")).json()["simulated_time"] == stopped["simulated_time"]
    assert (await client.get("/health")).status_code == 200


async def test_health_fails_while_kafka_does(client, publisher) -> None:
    publisher.refuse = 1_000
    await client.post("/start")
    await asyncio.sleep(0.3)
    answer = await client.get("/health")
    assert answer.status_code == 503
    assert "no broker" in answer.json()["error"]


async def test_speed_changes_and_is_validated(client) -> None:
    assert (await client.put("/speed", json={"speed": 7})).json()["speed"] == 7
    assert (await client.put("/speed", json={"speed": 0})).status_code == 422


async def test_incidents(client) -> None:
    answer = await client.post("/incidents", json={"kind": "number_leak", "attacks": 3})
    assert answer.status_code == 201
    assert (await client.get("/status")).json()["incidents"] == [answer.json()]
    assert (await client.post("/incidents", json={"kind": "flood"})).status_code == 422


async def test_a_change_starts_with_the_next_day_and_can_end(client) -> None:
    kinds = (await client.get("/changes/kinds")).json()
    assert {kind["family"] for kind in kinds["kinds"]} == set(kinds["families"])
    assert kinds["shapes"] == ["sudden", "gradual", "temporary", "recurring"]
    answer = await client.post("/changes", json={"kind": "price_rise", "strength": 0.5})
    assert answer.status_code == 201
    change = answer.json()
    assert (change["number"], change["starts_at"]) == (0, "2026-03-02T04:00:00.000Z")
    later = await client.post("/changes", json={"kind": "fraud_wave", "in_days": 3})
    assert later.json()["starts_at"] == "2026-03-04T04:00:00.000Z"
    ended = (await client.post("/changes/0/end")).json()
    assert ended["ends_at"] == change["starts_at"]
    assert (await client.get("/status")).json()["changes"] == [ended, later.json()]
    assert (await client.post("/changes/2/end")).status_code == 404
    assert (await client.post("/changes", json={"kind": "flood"})).status_code == 422
    too_strong = {"kind": "price_rise", "strength": 2}
    assert (await client.post("/changes", json=too_strong)).status_code == 422


async def test_a_mystery_stays_one_until_somebody_reveals_it(client) -> None:
    hidden = {"number": 0, "hidden": True, "kind": None}
    answer = (await client.post("/changes/mystery")).json()
    assert {name: answer[name] for name in hidden} == hidden
    assert answer["starts_at"] is None
    assert (await client.get("/changes")).json() == [answer]
    [truth] = (await client.get("/changes", params={"reveal": True})).json()
    assert truth["hidden"] is True
    names = {kind["name"] for kind in (await client.get("/changes/kinds")).json()["kinds"]}
    assert truth["kind"] in names
    revealed = (await client.post("/changes/0/reveal")).json()
    assert revealed == truth | {"hidden": False}
    assert (await client.get("/changes")).json() == [revealed]


async def test_skipping_moves_the_start_of_the_live_payments(client) -> None:
    status = (await client.post("/skip", json={"days": 2})).json()
    assert status["live"] is False
    assert status["live_from"] == "2026-03-04T04:00:00.000Z"
    again = (await client.post("/skip", json={"days": 1})).json()
    assert again["live_from"] == "2026-03-05T04:00:00.000Z"
    assert (await client.post("/skip", json={"days": 0})).status_code == 422


async def test_a_day_shows_the_truth_and_publishes_nothing(client, publisher, contract) -> None:
    day = (await client.get("/days/60", params={"only_fraud": True, "limit": 500})).json()
    fraud = sum(number for name, number in day["schemes"].items() if name != "genuine")
    assert fraud == len(day["sample"]) > 0
    names = {scheme["name"] for scheme in (await client.get("/schemes")).json()}
    for payment in day["sample"]:
        assert payment.pop("scheme") in names
        contract("payment").validate(payment)
    assert publisher.messages == []


async def test_metrics_are_prometheus_text(client) -> None:
    text = (await client.get("/metrics")).text
    assert "# TYPE simulator_payments_total counter\nsimulator_payments_total 0" in text
    assert "simulator_running 0" in text
