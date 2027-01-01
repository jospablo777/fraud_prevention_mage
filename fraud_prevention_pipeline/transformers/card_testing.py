"""Finds devices that pay with many cards in a short time, as bots do that test stolen cards.
Stripe describes such tests, https://docs.stripe.com/disputes/prevention/card-testing

The model looks at one card at a time and sees a single small payment. On the device the
payments of all those cards come together. If any window of an hour holds payments with
`CARDS` cards, each payment in it becomes an alert, the first ones included.

The payments of a device come from several partitions of the topic `payments`, one per card,
so they arrive out of order after a pause of the stream. The rule does not depend on the
order, and the block remembers payments a day longer than the rule needs. The simulator stays
within 12 hours of the slowest partition. With real payments, this rule would miss some alerts
after a pause of more than a day.

A timer forgets a device a week after its last payment. The timers follow the clock of the
engine, because `device_payments` names no `event_time`. If they followed the payments, a single
one with a wrong date in the future would make the rule forget every device.

The payments of a device are stored as text, for the reason that `card_features` gives.
"""

from datetime import datetime

import orjson

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer

HOUR = 3_600_000  # in milliseconds
CARDS = 4  # docs/detection.md shows what other limits would find
PATIENCE = 24 * HOUR
WEEK = 7 * 24 * HOUR


@transformer
def card_testing(payments: list[dict], *args, **kwargs) -> list[dict]:
    recent, timers, alerts = kwargs["state"], kwargs["timers"], []
    now = kwargs["watermark"] or 0  # MageML has no time for its timers when it replays samples
    for device in kwargs["fired"]:
        recent.pop(device, None)
    for payment in payments:
        device = payment["device_id"]
        at = round(datetime.fromisoformat(payment["event_time"]).timestamp() * 1000)
        past = recent.get(device)
        seen = orjson.loads(past) if isinstance(past, str) else []  # version 2.0 stored lists
        seen.append({"at": at, "alerted": False, "payment": payment})
        seen.sort(key=lambda one: one["at"])
        for end in sorted({one["at"] for one in seen if at <= one["at"] < at + HOUR}):
            window = [one for one in seen if end - HOUR < one["at"] <= end]
            cards = len({one["payment"]["card_id"] for one in window})
            if cards < CARDS:
                continue
            evidence = {
                "device_id": device,
                "cards": cards,
                "payments": len(window),
                "first_at": window[0]["payment"]["event_time"],
            }
            for one in window:
                if not one["alerted"]:
                    one["alerted"] = True
                    alerts.append(alert(one["payment"], evidence))
        forgotten = seen[-1]["at"] - HOUR - PATIENCE
        recent[device] = orjson.dumps([one for one in seen if one["at"] > forgotten]).decode()
        timers[device] = now + WEEK
    return alerts


def alert(payment: dict, evidence: dict) -> dict:
    found = {
        "alert_id": f"card_testing:{payment['payment_id']}",
        "detector": "card_testing",
        "reasons": f"This device paid with {evidence['cards']} cards within an hour",
        "evidence": evidence,
    }
    return {"data": payment | found, "metadata": {"key": payment["card_id"]}}
