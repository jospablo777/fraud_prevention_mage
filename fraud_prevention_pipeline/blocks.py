"""Runs blocks from their files without MageML, for tests and measurements.

No service imports this module.
"""

from __future__ import annotations

import runpy
from collections.abc import Callable
from functools import cache
from pathlib import Path
from typing import Any

PROJECT = Path(__file__).parent
FOLDERS = {
    "conditional": "conditionals",
    "data_exporter": "data_exporters",
    "data_loader": "data_loaders",
    "transformer": "transformers",
}
DECORATORS = ("condition", "data_exporter", "data_loader", "transformer")

type Function = Callable[..., Any]


def block(name: str, kind: str = "transformer") -> Function:
    """The function of a block, with new values in the variables of its file."""
    return load(name, kind)[0]


def load(name: str, kind: str) -> tuple[Function, list[Function]]:
    """The decorated function of a block and its tests, loaded as MageML does."""
    found: list[Function] = []
    tests: list[Function] = []

    def keep_in(kept: list[Function]) -> Callable[[Function], Function]:
        return lambda function: kept.append(function) or function

    decorators = {decorator: keep_in(found) for decorator in DECORATORS}
    path = PROJECT / FOLDERS[kind] / f"{name}.py"
    runpy.run_path(str(path), init_globals=decorators | {"test": keep_in(tests)})
    return found[0], tests


def run_pipeline(name: str, **variables: Any) -> dict[str, Any]:
    """Runs the Python blocks of a pipeline as the exported service does.

    A block gets the outputs of its upstream blocks, its tests get its own output, and a
    condition that does not hold skips the block and all that follow from it. Returns the
    outputs by block.
    """
    import yaml  # The images that only load single blocks do not have it.

    description = yaml.safe_load((PROJECT / "pipelines" / name / "metadata.yaml").read_text())
    variables = description.get("variables", {}) | variables
    outputs: dict[str, Any] = {}
    for one in description["blocks"]:
        if any(upstream not in outputs for upstream in one["upstream_blocks"]):
            continue
        inputs = [outputs[upstream] for upstream in one["upstream_blocks"]]
        conditions = [
            _loaded(condition["uuid"], "conditional")[0]
            for condition in description.get("conditionals", [])
            if one["uuid"] in condition["upstream_blocks"]
        ]
        if not all(condition(*inputs, **variables) for condition in conditions):
            continue
        function, tests = _loaded(one["uuid"], one["type"])
        outputs[one["uuid"]] = function(*inputs, **variables)
        for test in tests:
            test(outputs[one["uuid"]])
    return outputs


_loaded = cache(load)
