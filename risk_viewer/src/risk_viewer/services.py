"""A client of the service that scores the payments."""

from __future__ import annotations

from typing import Any

import httpx2

PIPELINE = "score_payments"
VALUE = "review_cost"


class ScoringService:
    """The API that MageML gives an exported service: stream status and broadcast values."""

    def __init__(self, url: str, token: str, transport: httpx2.BaseTransport | None = None) -> None:
        headers = {"Authorization": f"Bearer {token}"}
        self._client = httpx2.Client(base_url=url, headers=headers, timeout=5, transport=transport)

    def _get(self, path: str) -> dict[str, Any]:
        return self._client.get(path).raise_for_status().json()

    def streams(self) -> list[dict[str, Any]]:
        return self._get("/v1/streams")["streams"]

    def review_cost(self) -> float | None:
        """The value set from here, or None while the scorecard's own applies."""
        values = self._get(f"/v1/streams/{PIPELINE}/broadcast")["values"]
        return float(values[VALUE]["value"]) if VALUE in values else None

    def review_cost_history(self) -> list[dict[str, Any]]:
        """Every change with its author and reason, newest first."""
        if self.review_cost() is None:
            return []
        history = self._get(f"/v1/streams/{PIPELINE}/broadcast/{VALUE}/history")["history"]
        return sorted(history, key=lambda entry: entry["version"], reverse=True)

    def set_review_cost(self, value: float, by: str, reason: str) -> None:
        """Applies from the next batch of payments, without a restart."""
        self._client.put(
            f"/v1/streams/{PIPELINE}/broadcast/{VALUE}",
            json={"value": value, "by": by, "reason": reason},
        ).raise_for_status()
