"""Describes the messages that `card_features` refused, for whoever sent them."""

import json

from fraud_prevention_pipeline.features import timestamp

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer


@transformer
def refused_payments(payments: list[dict], *args, **kwargs) -> list[dict]:
    refused = []
    for payment in payments:
        if "refused" not in payment:
            continue
        data, metadata = payment["message"]["data"], payment["message"]["metadata"]
        refused.append(
            {
                "reason": payment["refused"],
                "payload": data if isinstance(data, str) else json.dumps(data),
                "key": metadata["key"],
                "partition": metadata["partition"],
                "offset": metadata["offset"],
                "published_at": timestamp(metadata["time"]),
            }
        )
    return refused
