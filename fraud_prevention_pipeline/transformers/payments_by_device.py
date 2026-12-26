"""Sends online payments on with the device as their key.

Kafka gives all messages with one key to one consumer. The payments arrive by card, and a bot
uses one device for many cards, so whoever looks for it has to read them by device.
"""

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer

COPIED = (
    "payment_id",
    "event_time",
    "card_id",
    "amount",
    "merchant_id",
    "category",
    "channel",
    "city",
    "country",
    "device_id",
    "fraud_probability",
    "expected_loss",
    "model_version",
)


@transformer
def payments_by_device(scored: list[dict], *args, **kwargs) -> list[dict]:
    return [
        {
            "data": {name: payment[name] for name in COPIED},
            "metadata": {"key": payment["device_id"]},
        }
        for payment in (message["data"] for message in scored)
        if payment["device_id"] is not None
    ]
