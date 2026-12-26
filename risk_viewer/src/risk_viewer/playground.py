"""A made-up cardholder, to try payments on the scorecard without sending any.

The payments go through `observe`, the function that computes the features in the stream.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from fraud_prevention_pipeline.features import observe

HOME = "Ghent"
PLACES = {
    "Ghent": ("BE", 51.05, 3.72),
    "Brussels": ("BE", 50.85, 4.35),
    "Barcelona": ("ES", 41.39, 2.17),
    "New York": ("US", 40.71, -74.01),
    "Bangkok": ("TH", 13.76, 100.50),
}
TODAY = datetime(2026, 3, 19, tzinfo=UTC)

# Two weeks of a cardholder: every how many days, at what time, what and how much.
HABITS = (
    (1, 12, 15, "restaurants", "contactless", 13.50),
    (1, 17, 40, "groceries", "contactless", 24.10),
    (2, 8, 5, "transport", "contactless", 3.20),
    (3, 20, 45, "marketplace", "online", 32.00),
    (4, 21, 10, "digital_goods", "online", 7.99),
    (5, 19, 30, "food_delivery", "online", 27.40),
    (6, 9, 20, "fuel", "chip", 58.00),
    (7, 16, 0, "clothing", "online", 64.90),
    (7, 15, 0, "leisure", "chip", 18.00),
    (9, 11, 0, "pharmacy", "contactless", 11.30),
    (10, 21, 30, "electronics", "online", 89.00),
    (12, 20, 0, "travel", "online", 145.00),
)


@dataclass(frozen=True, slots=True)
class Attempt:
    """What the reader may choose about a payment."""

    amount: float = 14.2
    category: str = "restaurants"
    channel: str = "contactless"
    shop: str = "usual"
    device: str = "own"
    city: str = HOME
    hour: int = 12
    times: int = 1

    def payments(self) -> list[dict[str, Any]]:
        """The same payment as often as asked, four minutes apart."""
        start = TODAY + timedelta(hours=self.hour, minutes=5)
        device = {"own": "own-phone", "new": "unknown-device", "hidden": None}[self.device]
        return [
            _payment(
                start + timedelta(minutes=4 * number),
                self.amount,
                self.category,
                self.channel,
                f"{self.shop}-{self.category}",
                device,
                self.city,
            )
            for number in range(self.times)
        ]


SCENARIOS = {
    "Lunch as usual": Attempt(),
    "Dinner on holiday": Attempt(68, "restaurants", "chip", "new", "own", "Barcelona", 20),
    "Stolen number": Attempt(349, "electronics", "online", "new", "new", "New York", 3),
    "Account takeover": Attempt(480, "travel", "online", "usual", "new", "Bangkok", 11),
    "Stolen card": Attempt(18.4, "groceries", "contactless", "new", "own", HOME, 18),
    "Bot with card numbers": Attempt(1, "digital_goods", "online", "new", "new", "New York", 4, 4),
}


def features_of(attempt: Attempt) -> dict[str, Any]:
    """The features of the last payment of an attempt, after two weeks of habits."""
    history = [
        _payment(
            TODAY - timedelta(days=day) + timedelta(hours=hour, minutes=minute),
            amount,
            category,
            channel,
            f"usual-{category}",
            "own-phone" if channel == "online" else None,
            HOME,
        )
        for every, hour, minute, category, channel, amount in HABITS
        for day in range(every, 15, every)
    ]
    profile, features = None, {}
    for payment in sorted(history, key=lambda one: one["event_time"]) + attempt.payments():
        features, profile = observe(profile, payment)
    return features


def _payment(
    at: datetime,
    amount: float,
    category: str,
    channel: str,
    shop: str,
    device: str | None,
    city: str,
) -> dict[str, Any]:
    country, latitude, longitude = PLACES[city]
    return {
        "payment_id": "try",
        "event_time": f"{at:%Y-%m-%dT%H:%M:%S}.000Z",
        "card_id": "you",
        "amount": float(amount),
        "merchant_id": shop,
        "category": category,
        "channel": channel,
        "device_id": device if channel == "online" else None,
        "city": city,
        "country": country,
        "latitude": latitude,
        "longitude": longitude,
    }
