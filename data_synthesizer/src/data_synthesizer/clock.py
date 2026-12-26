"""Simulated time."""

from __future__ import annotations

import time


class Clock:
    """Runs `speed` times as fast as the computer's clock."""

    def __init__(self, time_ms: int, speed: float) -> None:
        self.speed = speed
        self._set(time_ms)

    def now(self) -> int:
        return self._from_ms + int((time.monotonic() - self._since) * 1000 * self.speed)

    def change(self, *, time_ms: int | None = None, speed: float | None = None) -> None:
        """Go on from a time or at another speed."""
        self._set(self.now() if time_ms is None else time_ms)
        self.speed = self.speed if speed is None else speed

    def _set(self, time_ms: int) -> None:
        self._from_ms = time_ms
        self._since = time.monotonic()
