import json
import runpy
from collections.abc import Callable
from itertools import count
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

PROJECT = Path(__file__).resolve().parents[1]
PUBLISHED_MS = 1_798_279_200_123  # 2026-12-26T10:00:00.123Z


@pytest.fixture(scope="session")
def contract():
    def validator(name: str) -> Draft202012Validator:
        path = PROJECT.parent / "contracts" / f"{name}.schema.json"
        return Draft202012Validator(json.loads(path.read_text()))

    return validator


@pytest.fixture(scope="session")
def block() -> Callable[[str], Callable[..., Any]]:
    """The function of a block, loaded from its file as MageML loads it."""

    def load(name: str) -> Callable[..., Any]:
        path = PROJECT / "transformers" / f"{name}.py"
        decorators = {"transformer": lambda function: function}
        return runpy.run_path(str(path), init_globals=decorators)[name]

    return load


@pytest.fixture
def payment() -> Callable[..., dict[str, Any]]:
    """A valid payment. Keyword arguments replace its fields."""
    number = count()

    def make(**fields: Any) -> dict[str, Any]:
        return {
            "payment_id": f"{next(number):016x}",
            "event_time": "2026-03-02T12:00:00.000Z",
            "card_id": "card-00001",
            "amount": 21.5,
            "merchant_id": "shop-0001",
            "category": "groceries",
            "channel": "contactless",
            "device_id": None,
            "city": "Ghent",
            "country": "BE",
            "latitude": 51.05,
            "longitude": 3.72,
        } | fields

    return make


@pytest.fixture
def message() -> Callable[..., dict[str, Any]]:
    """A payment as the Kafka source hands it over."""
    offset = count()

    def make(data: Any, key: str | None = "card-00001") -> dict[str, Any]:
        metadata = {"key": key, "partition": 0, "offset": next(offset), "time": PUBLISHED_MS}
        return {"data": data, "metadata": metadata | {"topic": "payments"}}

    return make
