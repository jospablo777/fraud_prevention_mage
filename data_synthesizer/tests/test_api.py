import asyncio
import gc
import time
import weakref
from pathlib import Path

import httpx2
import pytest
from conftest import MemoryPublisher

from data_synthesizer import lab, runner
from data_synthesizer.api import create_app
from data_synthesizer.simulation import Simulation
from data_synthesizer.studio import compare, picture

YAML = {"content-type": "application/yaml"}
SCENARIOS = Path(__file__).resolve().parents[2] / "scenarios"


@pytest.fixture
def publisher() -> MemoryPublisher:
    return MemoryPublisher()


@pytest.fixture
async def client(settings, publisher):
    settings.auto_start, settings.history_days, settings.speed = False, 0, 5_000
    settings.scenarios_folder = SCENARIOS
    app = create_app(settings, publisher)
    async with (
        app.router.lifespan_context(app),
        httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app), base_url="http://localhost"
        ) as client,
    ):
        yield client


async def eventually(client, path: str, holds, seconds: float = 10.0):
    """The first answer for which something holds. A busy computer may need longer for it."""
    async with asyncio.timeout(seconds):
        while not holds(answer := await client.get(path)):
            await asyncio.sleep(0.02)
    return answer


async def test_start_and_stop(client) -> None:
    status = (await client.get("/status")).json()
    assert status["running"] is False
    assert status["simulated_time"] == "2026-03-02T04:00:00.000Z"
    assert (await client.post("/start")).json()["running"] is True
    await eventually(client, "/status", lambda answer: answer.json()["payments"] > 0)
    stopped = (await client.post("/stop")).json()
    assert stopped["running"] is False
    await asyncio.sleep(0.2)
    assert (await client.get("/status")).json()["simulated_time"] == stopped["simulated_time"]
    assert (await client.get("/health")).status_code == 200


async def test_health_fails_while_kafka_does(client, publisher) -> None:
    publisher.refuse = 1_000
    await client.post("/start")
    answer = await eventually(client, "/health", lambda answer: answer.status_code == 503)
    assert "no broker" in answer.json()["error"]


async def test_nothing_starts_before_kafka_tells_the_day(client, publisher, monkeypatch) -> None:
    """It would get the date of the first live day, and the stored changes would be unknown."""
    monkeypatch.setattr(runner, "FIRST_RETRY_SECONDS", 0.05)
    publisher.away = True
    await client.post("/start")
    await eventually(client, "/health", lambda answer: answer.status_code == 503)
    requests = {
        "/incidents": {"kind": "number_leak"},
        "/skip": {"days": 1},
        "/changes": {"kind": "price_rise"},
        "/changes/mystery": None,
        "/scenarios/01-calm/start": None,
        "/calm": None,
    }
    for path, body in requests.items():
        answer = await client.post(path, json=body)
        assert answer.status_code == 503, path
        assert "Try again in a moment" in answer.json()["detail"]
    assert (await client.get("/scenario")).status_code == 503
    publisher.away = False
    await eventually(client, "/health", lambda answer: answer.status_code == 200)
    for path, body in requests.items():
        assert (await client.post(path, json=body)).is_success, path
    assert (await client.get("/scenario")).is_success


async def test_a_restart_keeps_the_first_day_of_the_bank(settings, publisher) -> None:
    """HISTORY_DAYS counts for the first start. `make check` computes the bank from its answer."""
    settings.speed = 5_000
    for settings.history_days in (1, 7):
        app = create_app(settings, publisher)
        transport = httpx2.ASGITransport(app)
        async with (
            app.router.lifespan_context(app),
            httpx2.AsyncClient(transport=transport, base_url="http://localhost") as client,
        ):
            await eventually(client, "/status", lambda answer: answer.json()["payments"] > 0)
            assert (await client.get("/world")).json()["settings"]["history_days"] == 1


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
    names = {scheme["name"] for scheme in (await client.get("/world")).json()["schemes"]}
    for payment in day["sample"]:
        assert payment.pop("scheme") in names
        contract("payment").validate(payment)
    assert publisher.messages == []


async def test_metrics_are_prometheus_text(client) -> None:
    text = (await client.get("/metrics")).text
    assert "# TYPE simulator_payments_total counter\nsimulator_payments_total 0" in text
    assert "simulator_running 0" in text


async def test_a_scenario_is_loaded_from_its_text_and_from_the_folder(client) -> None:
    text = "title: Dear\nchanges: [{kind: price_rise, first_day: 2}]"
    answer = await client.post("/scenario", content=text, headers=YAML)
    assert answer.status_code == 201
    assert answer.json() == {"title": "Dear", "first_day": 56, "changes": 1, "incidents": 0}
    status = (await client.get("/status")).json()
    assert status["scenario"] == "Dear"
    assert status["changes"][0]["starts_at"] == "2026-03-03T04:00:00.000Z"
    names = [one["name"] for one in (await client.get("/scenarios")).json()]
    assert "05-fraudsters-learn" in names
    started = await client.post("/scenarios/05-fraudsters-learn/start")
    assert started.json()["title"] == "Fraudsters learn"
    assert "careful_fraudsters" in (await client.get("/scenarios/05-fraudsters-learn")).text
    assert (await client.get("/scenarios/..%2FREADME")).status_code == 404
    kept = (await client.get("/scenario")).text
    assert "careful_fraudsters" in kept
    assert "price_rise" not in kept, "the second scenario cancelled it before it began"


async def test_a_scenario_with_a_mistake_or_for_another_bank_is_refused(client) -> None:
    wrong = await client.post("/scenario", content="title: a\nchange: []", headers=YAML)
    assert wrong.status_code == 422
    assert "change: Extra inputs are not permitted" in wrong.json()["detail"]
    other = await client.post("/scenario", content="title: a\nbank: {seed: 9}", headers=YAML)
    assert other.status_code == 409
    assert "seed 9" in other.json()["detail"]
    assert (await client.get("/status")).json()["changes"] == []


async def test_everything_can_be_called_off(client) -> None:
    await client.post("/changes", json={"kind": "fraud_wave", "in_days": 9})
    [change] = (await client.post("/calm")).json()["changes"]
    assert change["ends_at"] <= change["starts_at"]


async def test_a_preview_sends_nothing(client, publisher) -> None:
    asked = {"changes": {"price_rise": 0.5}, "bank": {"imitation": 0.9}}
    both = (await client.post("/preview", json=asked)).json()
    assert both["changed"]["amount"] > 1.15 * both["calm"]["amount"]
    assert both["changed"]["near_cardholder"] > both["calm"]["near_cardholder"]
    assert publisher.messages == []
    assert (await client.post("/preview", json={"changes": {"flood": 1}})).status_code == 422
    huge = {"bank": {"cards": 60_000, "payments_per_day": 2.6}}
    answer = await client.post("/preview", json=huge)
    assert answer.status_code == 422
    assert answer.json()["detail"] == "A bank has 150,000 payments a day at most"


async def test_days_are_computed_one_at_a_time(client, monkeypatch) -> None:
    """Twelve previews at once needed more memory than the container has."""
    at_work, most, calm_days = 0, 0, []

    def slow(*_: object) -> dict[str, object]:
        nonlocal at_work, most
        at_work += 1
        most = max(most, at_work)
        time.sleep(0.02)
        at_work -= 1
        return {}

    for name in ("compare", "truth", "cardholder"):
        monkeypatch.setattr(lab, name, slow)
    monkeypatch.setattr(lab, "picture", lambda _, day: calm_days.append(day) or {})
    visitors = [client.post("/preview", json={"day": 60}) for _ in range(4)]
    visitors += [client.get(path) for path in ("/days/60", "/days/61", "/cardholders/7")]
    assert {answer.status_code for answer in await asyncio.gather(*visitors)} == {200}
    assert most == 1
    assert calm_days == [60]


def test_the_last_bank_is_gone_before_the_next_one_is_made() -> None:
    made: list[weakref.ref[Simulation]] = []

    def make(cards: int) -> Simulation:
        assert not [bank for bank in made if bank() is not None]
        bank = Simulation(cards=cards)
        made.append(weakref.ref(bank))
        compare(picture(bank, 60), bank, {"new_customers": 0.5}, 60)
        return bank

    gc.disable()  # it would free a bank that refers to itself, some time later
    try:
        bank_of = lab.last_only(make)
        for cards in (500, 500, 600, 500):
            bank_of(cards)
    finally:
        gc.enable()
    assert len(made) == 3


async def test_the_page_can_ask_who_a_cardholder_is(client) -> None:
    person = (await client.get("/cardholders/17", params={"days": 2})).json()
    assert person["card_id"] == "card-00017"
    assert (await client.get("/cardholders/2000")).status_code == 404
    world = (await client.get("/world")).json()
    assert world["settings"]["cards"] == 2_000
    assert world["settings"]["fraud_share"] == pytest.approx(0.00167, rel=0.01)
    assert sum(city["home"] for city in world["cities"]) == pytest.approx(1)


async def test_a_web_site_cannot_steer_the_bank(client) -> None:
    """A page of another site can send a request without content to every port of a computer."""
    for origin in ("cross-site", "same-site"):
        headers = {"Sec-Fetch-Site": origin}
        assert (await client.post("/changes/mystery", headers=headers)).status_code == 403
        assert (await client.get("/status", headers=headers)).status_code == 200
    assert (await client.get("/status")).json()["changes"] == []
    renamed = {"Host": "shop.example", "Sec-Fetch-Site": "same-origin"}
    assert (await client.post("/start", headers=renamed)).status_code == 400
    assert (await client.get("/status", headers=renamed)).status_code == 400
