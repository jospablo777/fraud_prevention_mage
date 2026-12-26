import httpx
import pytest

from risk_viewer.services import ScoringService, Simulator


def test_review_cost_changes_and_keeps_its_history(scoring_server) -> None:
    service = ScoringService("http://test", "secret", scoring_server.transport)
    assert service.review_cost() is None
    assert service.review_cost_history() == []
    service.set_review_cost(8, by="ana", reason="weekend team")
    service.set_review_cost(6.5, by="ana", reason="back to normal")
    assert service.review_cost() == 6.5
    assert [entry["value"] for entry in service.review_cost_history()] == [6.5, 8]


def test_a_refused_token_raises(scoring_server) -> None:
    service = ScoringService("http://test", "wrong", scoring_server.transport)
    with pytest.raises(httpx.HTTPStatusError):
        service.streams()


def test_the_simulator_takes_orders(simulator_server) -> None:
    simulator = Simulator("http://test", simulator_server.transport)
    simulator.set_speed(300)
    simulator.run(False)
    assert simulator.status()["speed"] == 300
    assert not simulator.status()["running"]
    assert simulator.start_incident("number_leak", 60, 90)["kind"] == "number_leak"
    assert simulator_server.changes[-1] == (
        "POST",
        "/incidents",
        {"kind": "number_leak", "attacks": 60, "minutes": 90},
    )
    assert simulator.schemes()["card_testing"] == "A bot tries numbers"
    assert len(simulator.fraud(60)) == 4
