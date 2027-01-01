"""Checks payments and fraud reports, as the files in ../contracts describe them.

What gets through can be stored in Kafka, in the lake and in PostgreSQL. One message that a store
refuses would stop its stream for all the messages behind it. Other fields, and categories and
channels that nobody knows, are no reason to refuse a payment. The scorecard has points for an
unknown name, and the monitoring tells people about it.

Sources:
  Fowler (2011), Tolerant Reader, on reading no more than what is needed,
      https://martinfowler.com/bliki/TolerantReader.html
  PostgreSQL Global Development Group, Character Types, on the character with code zero,
      https://www.postgresql.org/docs/current/datatype-character.html
  Yergeau (2003), UTF-8, a transformation format of ISO 10646, RFC 3629, on surrogate pairs,
      https://www.rfc-editor.org/rfc/rfc3629
"""

import re
from collections.abc import Mapping
from datetime import datetime
from typing import Any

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
# The smallest and the largest value. An amount has room for ten times more in PostgreSQL.
NUMBERS = {"amount": (0, 1_000_000_000), "latitude": (-90, 90), "longitude": (-180, 180)}
FIELDS = (*TEXTS, *NUMBERS, "device_id")

LONGEST = 200  # characters
# Levels of lists and objects in a field that nobody asked for. MageML looks for the key of a
# message, which leads to the past of the card, in at most 127 levels of JSON.
DEEPEST = 100
# PostgreSQL cannot store the character with code zero. The other ones are halves of a pair, and
# UTF-8 has no bytes for them.
UNSTORABLE = re.compile("[\0\ud800-\udfff]")
# A time of this century. Programs that lack a date often send one of the year 1 or of 1970.
TIME = re.compile(r"20\d\d-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", re.ASCII)


class BrokenMessage(ValueError):
    """Says how a message breaks its contract."""


def check_payment(payment: Mapping[str, Any]) -> int:
    """The time of a payment in milliseconds since 1970."""
    for name in TEXTS:
        _text(payment, name)
    if payment.get("device_id", "") is not None:
        _text(payment, "device_id")
    for name in NUMBERS:
        _number(payment, name)
    if len(payment) > len(FIELDS) and _levels(payment) > DEEPEST:
        raise BrokenMessage(f"Another field has more than {DEEPEST} levels")
    return _time(payment, "event_time")


def check_report(report: Mapping[str, Any]) -> int:
    """The time of a fraud report in milliseconds since 1970."""
    for name in ("payment_id", "card_id", "reported_at"):
        _text(report, name)
    _number(report, "amount")
    return _time(report, "reported_at")


def _text(message: Mapping[str, Any], name: str) -> None:
    value = message.get(name)
    if not isinstance(value, str) or not 0 < len(value) <= LONGEST or UNSTORABLE.search(value):
        raise BrokenMessage(f"{name} is not a storable text of 1 to {LONGEST} characters")


def _number(message: Mapping[str, Any], name: str) -> None:
    value, (least, most) = message.get(name), NUMBERS[name]
    if type(value) not in (int, float) or not least <= value <= most:
        raise BrokenMessage(f"{name} is not a number from {least} to {most}")


def _levels(value: Any) -> int:
    """How often lists and objects lie inside each other. It stops counting after `DEEPEST`."""
    levels, inside = 0, [value]
    while inside and levels <= DEEPEST:
        holders = [one for one in inside if isinstance(one, list | Mapping)]
        inside = [i for one in holders for i in (one.values() if isinstance(one, Mapping) else one)]
        levels += bool(holders)
    return levels


def _time(message: Mapping[str, Any], name: str) -> int:
    try:
        if TIME.fullmatch(message[name]):
            return round(datetime.fromisoformat(message[name]).timestamp() * 1000)
    except ValueError:  # such as the 31st of June
        pass
    raise BrokenMessage(f"{name} is not a time such as 2026-01-31T09:30:00.125Z")
