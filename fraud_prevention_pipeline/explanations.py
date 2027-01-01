"""Sentences that tell an analyst what a feature says about a payment."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from fraud_prevention_pipeline.features import MEMORY_DAYS

# The features as people call them.
NAMES = {
    "amount": "Amount",
    "times_usual_amount": "Times the usual amount",
    "spent_24h": "Spent in 24 hours",
    "payments_1h": "Payments in an hour",
    "payments_24h": "Payments in 24 hours",
    "small_payments_1h": "Small payments in an hour",
    "same_amount_1h": "Same amount in an hour",
    "minutes_since_last": "Minutes since the last payment",
    "travel_kmh": "Travel speed",
    "shop_days": "Days with the shop",
    "device_days": "Days with the device",
    "country_days": "Days with the country",
    "category_share": "Share of the category",
    "hour_share": "Share of the time of day",
    "history_days": "Age of the card's history",
    "channel": "Channel",
    "category": "Category",
}

# Details that tell the same story. People read six themes faster than 17 details, and related
# details get misread one by one: Jullum et al. (2021), groupShapley: Efficient prediction
# explanation with Shapley values for feature groups, https://arxiv.org/abs/2106.12228
THEMES = {
    "Amount": ("amount", "times_usual_amount", "spent_24h"),
    "Pace": (
        "payments_1h",
        "payments_24h",
        "small_payments_1h",
        "same_amount_1h",
        "minutes_since_last",
    ),
    "Place": ("travel_kmh", "country_days"),
    "Shop and goods": ("shop_days", "category", "category_share"),
    "Device and channel": ("device_days", "channel"),
    "Time and history": ("hour_share", "history_days"),
}
THEME = {feature: theme for theme, features in THEMES.items() for feature in features}

CHANNELS = {
    "chip": "The terminal read the chip",
    "contactless": "Contactless payment",
    "online": "Online payment",
    "swipe": "The terminal read the magnetic stripe",
}


def plain(name: str) -> str:
    """A name from the data as people write it: `digital_goods` as digital goods."""
    return name.replace("_", " ")


def sentence(feature: str, payment: Mapping[str, Any]) -> str:
    """What `feature` says about a payment that has its features."""
    value = payment[feature]
    category = plain(payment["category"])
    match feature:
        case "amount":
            return f"Amount of €{value:,.2f}"
        case "times_usual_amount":
            return f"{value:.1f} times the usual amount of the card"
        case "spent_24h":
            return f"€{value:,.2f} spent in 24 hours"
        case "payments_1h":
            return _count(value, "payment", "in the last hour")
        case "payments_24h":
            return _count(value, "payment", "in the last 24 hours")
        case "small_payments_1h":
            return _count(value, "payment", "of up to €2.00 in the last hour")
        case "same_amount_1h":
            return f"{_count(value, 'payment', 'of')} €{payment['amount']:,.2f} in the last hour"
        case "minutes_since_last":
            if value is None:
                return "First payment of the card"
            return f"{_duration(value / 1440)} after the payment before"
        case "travel_kmh":
            if value is None:
                return "No earlier payment to compare the place with"
            return f"{value:,.0f} km/h from the place of the payment before"
        case "shop_days":
            return _relation(value, "this shop")
        case "device_days":
            if value is not None:
                return _relation(value, "this device")
            return (
                "The device hides its identity" if payment["channel"] == "online" else "No device"
            )
        case "country_days":
            return _relation(value, "this country")
        case "category_share":
            return f"{value:.0%} of the card's payments are for {category}"
        case "hour_share":
            return f"{value:.0%} of the card's payments are made at this time of day"
        case "history_days":
            return f"Card known for {_duration(value)}"
        case "channel":
            return CHANNELS.get(value, value)
        case "category":
            return f"The shop sells {category}"
    raise ValueError(f"No sentence for {feature}")


def value_text(feature: str, value: Any) -> str:
    """A value with its unit, such as 3.2 times, 15 minutes or new."""
    match feature:
        case "amount" | "spent_24h":
            return f"€{value:,.2f}" if value < 100 else f"€{value:,.0f}"
        case "times_usual_amount":
            return f"{value:.1f} times" if value >= 0.1 else f"{value:.2g} times"
        case "minutes_since_last":
            return "first payment" if value is None else _duration(value / 1440, MEMORY_DAYS * 99)
        case "travel_kmh":
            return "first payment" if value is None else f"{value:,.0f} km/h"
        case "device_days" if value is None:
            return "no device"
        case "shop_days" | "device_days" | "country_days" | "history_days":
            return "new" if value == 0 else _duration(value)
        case "category_share" | "hour_share":
            return f"{value:.0%}" if value >= 0.01 else f"{value:.1%}"
        case "channel" | "category":
            return plain(value)
    return f"{value:,.0f}"


def usual_amount(payment: Mapping[str, Any]) -> float:
    """What the card usually pays, which `times_usual_amount` was measured against."""
    return max(0.0, (1 + payment["amount"]) / max(payment["times_usual_amount"], 1e-3) - 1)


def _count(number: int, noun: str, period: str) -> str:
    return f"{number} {noun}{'' if number == 1 else 's'} {period}"


def _relation(days: float, thing: str) -> str:
    if days == 0:
        return f"First payment with {thing}" if "device" in thing else f"First payment in {thing}"
    return f"The card met {thing} {_duration(days)} ago"


def _duration(days: float, longest: float = MEMORY_DAYS) -> str:
    if days >= longest:
        return f"{longest:.0f} days or more"
    for size, unit in ((1.0, "day"), (1 / 24, "hour"), (1 / 1440, "minute")):
        if days >= size:
            return _count(round(days / size), unit, "").rstrip()
    return "less than a minute"
