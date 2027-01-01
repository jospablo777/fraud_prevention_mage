"""Writes the results of the commands."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fraud_ml.paths import REPOSITORY


def write(path: Path, text: str) -> None:
    write_bytes(path, text.encode())


def write_bytes(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    print(f"wrote {path.relative_to(REPOSITORY)}")


def write_json(path: Path, content: Any) -> None:
    write(path, json.dumps(content, indent=2) + "\n")
