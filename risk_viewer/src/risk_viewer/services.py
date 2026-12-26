"""Clients of the two services: the one that scores and the one that simulates."""

from __future__ import annotations

from typing import Any

import httpx

PIPELINE = "score_payments"
VALUE = "review_cost"


class ScoringService:
    """The API that MageML gives an exported service: stream status and broadcast values."""

    def __init__(self, url: str, token: str, transport: httpx.BaseTransport | None = None) -> None:
        headers = {"Authorization": f"Bearer {token}"}
        self._client = httpx.Client(base_url=url, headers=headers, timeout=5, transport=transport)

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


class Simulator:
    def __init__(self, url: str, transport: httpx.BaseTransport | None = None) -> None:
        self._client = httpx.Client(base_url=url, timeout=10, transport=transport)

    def _ask(self, method: str, path: str, **options: Any) -> Any:
        return self._client.request(method, path, **options).raise_for_status().json()

    def status(self) -> dict[str, Any]:
        return self._ask("GET", "/status")

    def run(self, running: bool) -> None:
        self._ask("POST", "/start" if running else "/stop")

    def set_speed(self, speed: float) -> None:
        self._ask("PUT", "/speed", json={"speed": speed})

    def start_incident(self, kind: str, attacks: int, minutes: int) -> dict[str, Any]:
        return self._ask(
            "POST", "/incidents", json={"kind": kind, "attacks": attacks, "minutes": minutes}
        )

    def schemes(self) -> dict[str, str]:
        """The kinds of fraud it knows, each with its story."""
        return {scheme["name"]: scheme["story"] for scheme in self._ask("GET", "/schemes")}

    def fraud(self, day: int) -> list[dict[str, Any]]:
        """The fraudulent payments of a simulated day, with a scheme that no message carries."""
        options = {"only_fraud": True, "limit": 10_000}
        return self._ask("GET", f"/days/{day}", params=options)["sample"]
