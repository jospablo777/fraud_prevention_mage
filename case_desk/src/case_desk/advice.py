"""What an analyst can check first, one question per reason of a score.

A reason says what is unusual for this card. The check names somebody to ask or a part of the
page to look at, and its answer can speak for the cardholder as well as against. The texts are
fixed, so the same reason always leads to the same check.

Sources:
  Stripe, Card testing, the small payments with which thieves find out if a stolen card works,
      https://docs.stripe.com/disputes/prevention/card-testing
  Ghassemi, Oakden-Rayner and Beam (2021), The false hope of current approaches to explainable
      artificial intelligence in health care, why a reason needs a check by the reader,
      https://doi.org/10.1016/S2589-7500(21)00208-9
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from fraud_prevention_pipeline.explanations import THEME, plain

MOST = 4
LEAST = 1.0  # percentage points. A weaker reason needs no check.


def check(feature: str, values: Mapping[str, Any], payment: Mapping[str, Any]) -> str | None:
    """What to check about a detail that raises the score."""
    goods = plain(values["category"])
    online = values["channel"] == "online"
    match feature:
        case "amount":
            return "Ask the cardholder for the amount and what it was for."
        case "times_usual_amount":
            return "Look for another payment of this size in the history of the card."
        case "spent_24h" | "payments_24h" | "payments_1h":
            return "Go through the payments of the last day with the cardholder."
        case "small_payments_1h":
            return "Look at the small payments before this one. Thieves test a card with them."
        case "same_amount_1h":
            return "Ask the shop if it charged the same purchase more than once."
        case "minutes_since_last":
            return "Compare this payment with the one before it: shop, device and country."
        case "travel_kmh" if not online:
            return f"Ask where the card is now. It paid in {payment['city']}."
        case "travel_kmh" | "country_days":
            return f"Ask if the cardholder was in {payment['city']} that day."
        case "shop_days":
            return "Look at the other alerts of this shop."
        case "category_share":
            return f"Ask if the cardholder has a reason to buy {goods} now."
        case "category":
            return f"Ask the shop to hold the {goods} until the case is clear."
        case "device_days" if values["device_days"] is None:
            return "Ask with which phone or computer the cardholder paid. This one hides its name."
        case "device_days":
            return "Ask if the cardholder has a new phone or computer."
        case "channel" if values["channel"] == "swipe":
            return "Ask the shop why it swiped a card that has a chip."
        case "hour_share":
            return f"Ask if the cardholder paid at {payment['event_time']:%H:%M} UTC."
        case "history_days":
            return "The card is new. Ask if the right person received it."
    return None


def checks(
    points: Mapping[str, float], values: Mapping[str, Any], payment: Mapping[str, Any]
) -> list[dict[str, str]]:
    """The checks for the strongest reasons, one per theme. `points` are percentage points."""
    found: dict[str, dict[str, str]] = {}
    for feature in _strongest(points):
        text = check(feature, values, payment)
        if text and THEME[feature] not in found:
            found[THEME[feature]] = {"feature": feature, "text": text}
    return list(found.values())[:MOST]


def _strongest(points: Mapping[str, float]) -> Iterable[str]:
    return sorted(
        (name for name in points if points[name] >= LEAST), key=lambda name: -points[name]
    )
