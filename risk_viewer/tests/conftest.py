"""A small Delta table, and stand-ins for the services behind the pages."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from functools import cache
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake

from risk_viewer import playground
from risk_viewer.lake import Lake

NOW = datetime(2026, 3, 2, 12, tzinfo=UTC)
DAYS = 16


@pytest.fixture(scope="session", autouse=True)
def delta_extension() -> None:
    duckdb.sql("INSTALL delta")


@cache
def usual() -> dict[str, Any]:
    """A payment with its features, as the stream writes it."""
    lunch = playground.Attempt()
    [payment] = lunch.payments()
    facts = {"card_id": "", "amount": 100.0, "review_cost": 5.0, "model_version": "2.0.0"}
    return payment | playground.features_of(lunch) | facts


def scored_payment(minute: int) -> dict[str, Any]:
    """A payment of so many minutes ago. The first of each hour is an alert, made online.

    All but the newest hundred waited for a minute, as they do while the stream is behind.
    """
    time, alert = NOW - timedelta(minutes=minute), minute % 60 == 0
    waited = timedelta(milliseconds=40) if minute < 100 else timedelta(minutes=1)
    online = {"channel": "online", "device_id": f"device-{minute % 240}", "city": "Brussels"}
    return (
        usual()
        | {
            "payment_id": f"p-{minute}",
            "card_id": f"card-{minute % 100:05d}",
            "event_time": time,
            "event_date": f"{time:%Y-%m-%d}",
            "published_at": time,
            "scored_at": time + waited,
            "fraud_probability": 0.6 if alert else 0.0004,
            "expected_loss": 75.0 if alert else 0.05,
            "is_alert": alert,
        }
        | (online if alert else {})
    )


@pytest.fixture(scope="session")
def scored() -> pa.Table:
    """A payment a minute."""
    return pa.Table.from_pylist([scored_payment(minute) for minute in range(DAYS * 1440)])


@pytest.fixture(scope="session")
def reports() -> pa.Table:
    """Every second alert was fraud, and so was one payment that raised none."""
    caught = [f"p-{minute}" for minute in range(0, DAYS * 1440, 120)]
    return pa.table({"payment_id": [*caught, "p-14401"]})


@pytest.fixture(scope="session")
def lake_root(scored: pa.Table, tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("lake")
    write_deltalake(str(root / "scored_payments"), scored, partition_by=["event_date"])
    return root


@pytest.fixture(scope="session")
def lake(lake_root: Path) -> Lake:
    return Lake(str(lake_root))


@pytest.fixture(params=["created", "first minutes", "new day"])
def young_lake(request: pytest.FixtureRequest, scored: pa.Table, tmp_path: Path) -> Lake:
    """The table while the stream starts: without a payment, or without those under review.

    The files of a new day are there before the commit that makes them part of the table.
    """
    path = tmp_path / "scored_payments"
    DeltaTable.create(str(path), scored.schema, partition_by=["event_date"])
    if request.param != "created":
        minutes = 30 if request.param == "first minutes" else 2000
        write_deltalake(str(path), scored.slice(10_000, minutes), mode="append")
    if request.param != "first minutes":
        (path / "event_date=2026-03-03").mkdir()
        (path / "event_date=2026-03-03" / "part-0.parquet").write_bytes(b"not committed")
    return Lake(str(tmp_path))


class FakeServer:
    """Answers with what a test puts in `answers`, and records what it is asked to change."""

    def __init__(self, answers: dict[str, Any], token: str | None = None) -> None:
        self.answers = answers
        self.token = token
        self.changes: list[tuple[str, str, Any]] = []
        self.react: Callable[[str, Any], None] | None = None

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.token and request.headers.get("authorization") != f"Bearer {self.token}":
            return httpx.Response(401)
        path = request.url.path
        if request.method != "GET":
            body = json.loads(request.content) if request.content else None
            self.changes.append((request.method, path, body))
            if self.react:
                self.react(path, body)
        answer = self.answers.get(path)
        return httpx.Response(404) if answer is None else httpx.Response(200, json=answer)

    @property
    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self)


REVIEW_COST = "/v1/streams/score_payments/broadcast/review_cost"


@pytest.fixture
def scoring_server() -> FakeServer:
    """The part of a MageML service's API that the dashboard calls."""
    stream = {
        "pipeline": "score_payments",
        "state": "running",
        "messages_in": 3600,
        "messages_out": 5200,
        "lag": {"0": 1, "1": 2},
        "last_error": None,
        "blocks": [{"p95_ms": 4.9}, {"p95_ms": None}],
    }
    failed = {"pipeline": "store_alerts", "state": "failed", "last_error": "no table"}
    history: list[dict[str, Any]] = []
    answers = {
        "/v1/streams": {"streams": [stream | failed | {"blocks": []}, stream]},
        "/v1/streams/score_payments/broadcast": {"values": {}},
    }
    server = FakeServer(answers, token="secret")

    def react(path: str, body: Any) -> None:
        if path == REVIEW_COST:
            history.append(body | {"version": len(history) + 1, "at": "2026-03-02T12:00:00Z"})
            answers["/v1/streams/score_payments/broadcast"] = {
                "values": {"review_cost": history[-1]}
            }
            answers[f"{REVIEW_COST}/history"] = {"history": history}
            answers[REVIEW_COST] = {"entry": history[-1]}

    server.react = react
    return server


@pytest.fixture
def simulator_server() -> FakeServer:
    status = {
        "running": True,
        "live": True,
        "waiting": False,
        "simulated_time": "2026-03-02T12:00:00.000Z",
        "day": 60,
        "speed": 60.0,
        "payments": 23_040,
        "fraud": 193,
        "last_error": None,
        "incidents": [],
    }
    truth = [
        {"payment_id": "p-0", "scheme": "card_testing", "amount": 1.0},
        {"payment_id": "p-60", "scheme": "stolen_number", "amount": 100.0},
        {"payment_id": "p-7", "scheme": "stolen_number", "amount": 50.0},
        {"payment_id": "not scored yet", "scheme": "stolen_number", "amount": 9.0},
    ]
    stories = [
        {"name": "card_testing", "story": "A bot tries numbers"},
        {"name": "stolen_number", "story": "Somebody buys with a stolen number"},
    ]
    started = {
        "kind": "number_leak",
        "started_at": "2026-03-02T12:00:00.000Z",
        "attacks": 60,
        "minutes": 60,
    }
    answers = {
        "/status": status,
        "/schemes": stories,
        "/days/60": {"sample": truth},
        "/days/59": {"sample": []},
        "/speed": status,
        "/start": status,
        "/stop": status,
        "/incidents": started,
    }
    server = FakeServer(answers)

    def react(path: str, body: Any) -> None:
        if path == "/speed":
            status["speed"] = body["speed"]
        elif path in ("/start", "/stop"):
            status["running"] = path == "/start"
        elif path == "/incidents":
            status["incidents"].append(started | body)

    server.react = react
    return server
