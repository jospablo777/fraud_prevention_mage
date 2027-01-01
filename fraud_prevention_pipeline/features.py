"""What a card's past says about its next payment.

`observe` compares a payment with the card's profile, returns the features and brings the
profile up to date. The stream calls it with MageML's keyed state. The training code calls
it payment by payment on simulated days, so both sides see the same numbers.

Sources:
  Whitrow et al. (2009), Transaction aggregation as a strategy for credit card fraud detection,
      https://doi.org/10.1007/s10618-008-0116-z
  Bahnsen et al. (2016), Feature engineering strategies for credit card fraud detection, also
      on the hours at which a card usually pays, https://doi.org/10.1016/j.eswa.2015.12.030
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, datetime
from math import asin, cos, exp, isfinite, log1p, radians, sin, sqrt
from typing import Any

MINUTE, HOUR, DAY = 60_000, 3_600_000, 86_400_000  # in milliseconds

# The fields of a payment, as in contracts/payment.schema.json.
TEXTS = (
    "payment_id",
    "event_time",
    "card_id",
    "merchant_id",
    "category",
    "channel",
    "city",
    "country",
)
NUMBERS = ("amount", "latitude", "longitude")
FIELDS = (*TEXTS, *NUMBERS, "device_id")
EVENT_TIME = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z")

CATEGORIES = (
    "clothing",
    "digital_goods",
    "electronics",
    "food_delivery",
    "fuel",
    "groceries",
    "leisure",
    "marketplace",
    "pharmacy",
    "restaurants",
    "transport",
    "travel",
)
CHANNELS = ("chip", "contactless", "online", "swipe")

FEATURES = (
    "amount",
    "times_usual_amount",
    "spent_24h",
    "payments_1h",
    "payments_24h",
    "small_payments_1h",
    "same_amount_1h",
    "minutes_since_last",
    "travel_kmh",
    "shop_days",
    "device_days",
    "country_days",
    "category_share",
    "hour_share",
    "history_days",
    "channel",
    "category",
)

SMALL_AMOUNT = 2.0

# A new card starts from the median payment (22.00), counted as three payments of its own.
MEDIAN_LOG_AMOUNT, PRIOR_PAYMENTS = log1p(22.0), 3

# How much a profile remembers. It bounds the state of a card at about 1 kB.
RECENT, SHOPS, DEVICES = 100, 24, 6
# Ages stop here. Without a limit they would grow past every value seen in training.
MEMORY_DAYS = 14.0
HOURS_PER_BLOCK = 3
BLOCKS = 24 // HOURS_PER_BLOCK


class BrokenPayment(ValueError):
    """Says how a message breaks the contract of a payment."""


def new_profile(at: int) -> dict[str, Any]:
    return {
        "since": at,
        "last_at": None,
        "last_place": None,
        "payments": 0,
        "log_amounts": 0.0,
        "recent_times": [],
        "recent_amounts": [],
        "hours": [0] * BLOCKS,
        "categories": {},
        "countries": {},
        "shops": [],
        "shops_since": [],
        "devices": [],
        "devices_since": [],
    }


def observe(
    profile: dict[str, Any] | None, payment: Mapping[str, Any], latest: float | None = None
) -> tuple[dict[str, Any], dict[str, Any]]:
    """The features of a payment, and the card's profile after it.

    Habits (usual amount, shares, known shops) come from the payments before this one.
    Counts and sums include it. A payment that breaks the contract, or whose time is later than
    `latest`, raises BrokenPayment and leaves the profile as it was.
    """
    at, amount, place = check(payment)
    if latest is not None and at > latest:
        raise BrokenPayment(f"event_time {payment['event_time']} lies in the future")
    if profile is None:
        profile = new_profile(at)

    times, amounts = [], []
    in_1h = same = 1
    small, spent = int(amount <= SMALL_AMOUNT), amount
    for time, paid in zip(profile["recent_times"], profile["recent_amounts"], strict=True):
        elapsed = at - time
        if elapsed >= DAY:
            continue
        times.append(time)
        amounts.append(paid)
        spent += paid
        if elapsed < HOUR:
            in_1h += 1
            small += paid <= SMALL_AMOUNT
            same += paid == amount
    times.append(at)
    amounts.append(amount)

    count, logs = profile["payments"], profile["log_amounts"]
    usual = (logs + PRIOR_PAYMENTS * MEDIAN_LOG_AMOUNT) / (count + PRIOR_PAYMENTS)
    since_last = speed = None
    if profile["last_at"] is not None:
        since_last = round(max(0, at - profile["last_at"]) / MINUTE, 3)
        speed = round(distance_km(profile["last_place"], place) / max(since_last / 60, 1 / 60), 1)

    block = at // HOUR % 24 // HOURS_PER_BLOCK
    hours, categories = profile["hours"], profile["categories"]
    category, country = payment["category"], payment["country"]
    kind = category if category in CATEGORIES else "unknown"
    countries, device = profile["countries"], payment["device_id"]
    features = {
        "amount": amount,
        "times_usual_amount": round(exp(log1p(amount) - usual), 3),
        "spent_24h": round(spent, 2),
        "payments_1h": in_1h,
        "payments_24h": len(times),
        "small_payments_1h": small,
        "same_amount_1h": same,
        "minutes_since_last": since_last,
        "travel_kmh": speed,
        "shop_days": meet(
            profile["shops"], profile["shops_since"], payment["merchant_id"], at, SHOPS
        ),
        "device_days": None
        if device is None
        else meet(profile["devices"], profile["devices_since"], device, at, DEVICES),
        "country_days": age(countries.setdefault(country, at), at),
        "category_share": round((categories.get(kind, 0) + 1) / (count + len(CATEGORIES)), 4),
        "hour_share": round((hours[block] + 1) / (count + BLOCKS), 4),
        "history_days": age(profile["since"], at),
        "channel": payment["channel"],
        "category": category,
    }

    hours[block] += 1
    categories[kind] = categories.get(kind, 0) + 1
    profile["recent_times"], profile["recent_amounts"] = times[-RECENT:], amounts[-RECENT:]
    profile["payments"], profile["log_amounts"] = count + 1, logs + log1p(amount)
    profile["last_at"], profile["last_place"] = at, place
    return features, profile


def meet(known: list[str], since: list[int], name: str, at: int, limit: int) -> float:
    """Days since the card first met a shop or a device: 0.0 for a new one.

    An age says more than a yes or no. After one fraudulent payment the fraudster's device
    is known too, but it has been known for minutes. The list keeps the last used at the end
    and forgets the first.
    """
    if name in known:
        place = known.index(name)
        known.append(known.pop(place))
        since.append(since.pop(place))
    else:
        known.append(name)
        since.append(at)
        if len(known) > limit:
            del known[0], since[0]
    return age(since[-1], at)


def age(since: int, at: int) -> float:
    """Days between two times, up to `MEMORY_DAYS`."""
    return min(round((at - since) / DAY, 4), MEMORY_DAYS)


def check(payment: Mapping[str, Any]) -> tuple[int, float, list[float]]:
    """Time in milliseconds, amount and place, if the payment keeps its contract.

    A category or a channel that nobody knows is no reason to refuse a payment. The scorecard has
    points for an unknown name, and the monitoring tells people about it.
    """
    for name in TEXTS:
        if not isinstance(payment.get(name), str):
            raise BrokenPayment(f"{name} is not text")
    for name in NUMBERS:
        value = payment.get(name)
        if type(value) not in (int, float) or not isfinite(value):
            raise BrokenPayment(f"{name} is not a number")
    if not isinstance(payment.get("device_id", 0), str | None):
        raise BrokenPayment("device_id is neither text nor null")
    if not EVENT_TIME.fullmatch(payment["event_time"]):
        raise BrokenPayment("event_time is not a time such as 2026-01-31T09:30:00.125Z")
    try:
        at = round(datetime.fromisoformat(payment["event_time"]).timestamp() * 1000)
    except ValueError as error:  # such as the 31st of June
        raise BrokenPayment(f"event_time is not a date: {error}") from None
    amount, latitude, longitude = (payment[name] for name in NUMBERS)
    if amount < 0:
        raise BrokenPayment("amount is negative")
    if abs(latitude) > 90 or abs(longitude) > 180:
        raise BrokenPayment("latitude and longitude are not a place on Earth")
    return at, float(amount), [latitude, longitude]


def timestamp(time_ms: float) -> str:
    """A time in the form the contracts ask for: 2026-01-31T09:30:00.125Z."""
    moment = datetime.fromtimestamp(time_ms / 1000, UTC)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def distance_km(one: list[float], other: list[float]) -> float:
    """Great-circle distance between two places given as latitude and longitude (haversine)."""
    if one == other:
        return 0.0
    lat1, lon1, lat2, lon2 = map(radians, (*one, *other))
    half = sin((lat2 - lat1) / 2) ** 2 + cos(lat1) * cos(lat2) * sin((lon2 - lon1) / 2) ** 2
    return 12_742 * asin(sqrt(half))
