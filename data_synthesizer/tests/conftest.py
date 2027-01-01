import json
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import orjson
import pytest
from jsonschema import Draft202012Validator

from data_synthesizer.outbox import Message
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import Simulation

CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"


@pytest.fixture(scope="session")
def simulation() -> Simulation:
    """Shared by the tests that only read."""
    return Simulation()


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    for name in Settings.model_fields:
        monkeypatch.delenv(name.upper(), raising=False)
    return Settings(cards=2_000)


@pytest.fixture(scope="session")
def contract():
    def validator(name: str) -> Draft202012Validator:
        return Draft202012Validator(json.loads((CONTRACTS / f"{name}.schema.json").read_text()))

    return validator


class MemoryPublisher:
    """Stores messages and the clock together, as a Kafka transaction does."""

    def __init__(self) -> None:
        self.messages: list[Message] = []
        self.clock: dict[str, Any] | None = None
        self.refuse = 0  # calls that fail before anything is stored
        self.lose_answer = 0  # calls that store everything and then fail
        self.reading = True  # the reader group finishes everything at once, or nothing
        self.away = False  # no broker at all
        self.meanwhile: Callable[[], object] | None = None  # runs once, during a transaction

    async def start(self) -> dict[str, Any] | None:
        if self.away:
            raise ConnectionError("no broker")
        return self.clock

    async def publish(self, messages: Sequence[Message], clock: dict[str, Any]) -> None:
        if self.refuse:
            self.refuse -= 1
            raise ConnectionError("no broker")
        if self.meanwhile:
            happens, self.meanwhile = self.meanwhile, None
            happens()
        self.messages += messages
        self.clock = orjson.loads(orjson.dumps(clock))
        if self.lose_answer:
            self.lose_answer -= 1
            raise ConnectionError("no answer")

    async def read_until(self) -> int | None:
        return self.clock["time_ms"] if self.clock and self.reading else None

    async def stop(self) -> None: ...

    @property
    def payment_ids(self) -> list[str]:
        """Of the messages a consumer can read."""
        return [
            orjson.loads(message.value)["payment_id"]
            for message in self.messages
            if message.topic == "payments"
        ]
