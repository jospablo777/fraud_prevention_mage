import json
import runpy
from collections.abc import Callable
from functools import cache
from itertools import count
from pathlib import Path
from typing import Any

import pytest
import yaml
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


FOLDERS = {
    "conditional": "conditionals",
    "data_exporter": "data_exporters",
    "data_loader": "data_loaders",
    "transformer": "transformers",
}


@cache
def functions_of(kind: str, name: str) -> tuple[Callable[..., Any], list[Callable[..., None]]]:
    """The decorated function of a block and its tests."""
    found, tests = [], []
    run = dict.fromkeys(("condition", "data_exporter", "data_loader", "transformer"), found)
    decorators = {
        decorator: lambda function, kept=kept: kept.append(function) or function
        for decorator, kept in (run | {"test": tests}).items()
    }
    runpy.run_path(str(PROJECT / FOLDERS[kind] / f"{name}.py"), init_globals=decorators)
    return found[0], tests


@pytest.fixture(scope="session")
def run_pipeline() -> Callable[..., dict[str, Any]]:
    """Runs the Python blocks of a pipeline as the exported service does.

    A block gets the outputs of its upstream blocks, its tests get its own output, and a
    condition that does not hold skips the block and all that follow from it. Returns the
    outputs by block.
    """

    def run(pipeline: str, **variables: Any) -> dict[str, Any]:
        file = PROJECT / "pipelines" / pipeline / "metadata.yaml"
        description = yaml.safe_load(file.read_text())
        variables = description.get("variables", {}) | variables
        outputs: dict[str, Any] = {}
        for block in description["blocks"]:
            name, upstream = block["uuid"], block["upstream_blocks"]
            if any(one not in outputs for one in upstream):
                continue
            inputs = [outputs[one] for one in upstream]
            conditions = [
                functions_of("conditional", one["uuid"])[0]
                for one in description.get("conditionals", [])
                if name in one["upstream_blocks"]
            ]
            if not all(condition(*inputs, **variables) for condition in conditions):
                continue
            function, tests = functions_of(block["type"], name)
            outputs[name] = function(*inputs, **variables)
            for test in tests:
                test(outputs[name])
        return outputs

    return run
