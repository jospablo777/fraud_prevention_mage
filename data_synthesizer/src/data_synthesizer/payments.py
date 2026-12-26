"""Payments as columns, and as the messages that go to Kafka."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, fields
from typing import Any, Self

import numpy as np

from data_synthesizer.world import CATEGORIES, World

CHANNELS = ("contactless", "chip", "swipe", "online")
CONTACTLESS, CHIP, SWIPE, ONLINE = range(4)

GENUINE = -1  # instead of the number of a scheme or of an attack
NO_DEVICE = 0


@dataclass(frozen=True, slots=True)
class Payments:
    """`scheme` (an index of `attacks.SCHEMES`) and `attack` are the truth.

    No message carries them.
    """

    number: np.ndarray  # 64 random bits that identify the payment
    time_ms: np.ndarray
    card: np.ndarray
    cents: np.ndarray
    merchant: np.ndarray
    city: np.ndarray
    channel: np.ndarray
    device: np.ndarray
    scheme: np.ndarray
    attack: np.ndarray

    def __len__(self) -> int:
        return len(self.number)

    def __getitem__(self, rows: slice | np.ndarray) -> Self:
        return type(self)(*(getattr(self, column.name)[rows] for column in fields(self)))

    @classmethod
    def concat(cls, parts: Sequence[Self]) -> Self:
        names = [column.name for column in fields(cls)]
        return cls(*(np.concatenate([getattr(part, name) for part in parts]) for name in names))

    @property
    def is_fraud(self) -> np.ndarray:
        return self.scheme != GENUINE

    def in_order(self) -> Self:
        """Sorted by time. The payment's number breaks ties, so the order is always the same."""
        return self[np.lexsort((self.number, self.time_ms))]

    def messages(self, world: World) -> Iterator[dict[str, Any]]:
        """One dictionary per payment, as `contracts/payment.schema.json` describes."""
        cities = world.cities
        columns = zip(
            self.number.tolist(),
            timestamps(self.time_ms),
            self.card.tolist(),
            (self.cents / 100).tolist(),
            self.merchant.tolist(),
            world.merchants.category[self.merchant].tolist(),
            self.channel.tolist(),
            self.city.tolist(),
            self.device.tolist(),
            strict=True,
        )
        names, countries = cities.name.tolist(), cities.country.tolist()
        latitudes, longitudes = cities.latitude.tolist(), cities.longitude.tolist()
        categories = [name for name, *_ in CATEGORIES]
        for number, time, card, amount, merchant, category, channel, city, device in columns:
            yield {
                "payment_id": f"{number:016x}",
                "event_time": time,
                "card_id": card_id(card),
                "amount": amount,
                "merchant_id": f"shop-{merchant:04d}",
                "category": categories[category],
                "channel": CHANNELS[channel],
                "device_id": f"{device:016x}" if device else None,
                "city": names[city],
                "country": countries[city],
                "latitude": latitudes[city],
                "longitude": longitudes[city],
            }


def card_id(card: int) -> str:
    return f"card-{card:05d}"


def timestamps(time_ms: np.ndarray) -> list[str]:
    """UTC times as ISO 8601 text with milliseconds, such as 2026-01-31T09:30:00.125Z."""
    return np.char.add(time_ms.astype("datetime64[ms]").astype(str), "Z").tolist()
