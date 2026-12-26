import json
from pathlib import Path
from typing import Any

import orjson
import pytest
from jsonschema import Draft202012Validator

from data_synthesizer.outbox import Outbox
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
        self.messages: list[tuple[int, str, bytes]] = []
        self.clock: dict[str, Any] | None = None
        self.refuse = 0  # calls that fail before anything is stored
        self.lose_answer = 0  # calls that store everything and then fail
        self.reading = True  # the reader group finishes everything at once, or nothing

    async def start(self) -> dict[str, Any] | None:
        return self.clock

    async def publish(self, outbox: Outbox, rows: slice, clock: dict[str, Any]) -> None:
        if self.refuse:
            self.refuse -= 1
            raise ConnectionError("no broker")
        self.messages += zip(
            outbox.times[rows].tolist(), outbox.topics[rows], outbox.values[rows], strict=True
        )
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
        ids = []
        for _, topic, value in self.messages:
            if topic == "payments":
                ids.append(orjson.loads(value)["payment_id"])
        return ids
