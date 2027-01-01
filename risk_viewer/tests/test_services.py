import httpx2
import pytest

from risk_viewer.services import ScoringService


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
    with pytest.raises(httpx2.HTTPStatusError):
        service.streams()
