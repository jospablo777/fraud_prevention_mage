"""Runs the blocks of the MageML streams outside a stream."""

from __future__ import annotations

import runpy
from collections.abc import Callable
from typing import Any

from fraud_ml.paths import PIPELINE


def block(name: str) -> Callable[..., Any]:
    """The function of a transformer, loaded from its file as MageML loads it."""
    path = PIPELINE / "transformers" / f"{name}.py"
    decorators = {"transformer": lambda function: function}
    return runpy.run_path(str(path), init_globals=decorators)[name]
