"""Describes the messages that `card_features` refused, for whoever sent them.

Nothing in a refused message is known to be right. It may be too long for a message of Kafka,
which takes 1 MB by default, or nested too deeply to be written again. So a refusal holds the
start of the message, and the partition and the offset lead to all of it.
"""

import json

from fraud_prevention_pipeline.features import timestamp

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer

LONGEST = 2_000  # characters


@transformer
def refused_payments(payments: list[dict], *args, **kwargs) -> list[dict]:
    refused = []
    for payment in payments:
        if "refused" not in payment:
            continue
        data, metadata = payment["message"]["data"], payment["message"]["metadata"]
        try:
            payload = data if isinstance(data, str) else json.dumps(data)
        except RecursionError:
            payload = "(nested too deeply)"
        key = metadata["key"] and start(metadata["key"])
        refusal = {
            "reason": payment["refused"],
            "payload": start(payload),
            "key": key,
            "partition": metadata["partition"],
            "offset": metadata["offset"],
            "published_at": timestamp(metadata["time"]),
        }
        refused.append({"data": refusal, "metadata": {"key": key}})
    return refused


def start(text: str) -> str:
    """The first characters, with a question mark for each one that UTF-8 cannot hold."""
    return text[:LONGEST].encode(errors="replace").decode()
