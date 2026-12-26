"""Adds the probability of fraud and decides which payments deserve a review.

A payment costs `amount + fraud_fee` if it is fraud and nobody stops it. A review pays off
when that loss, times the probability, is larger than what the review costs.
"""

from time import time

from fraud_prevention_pipeline.features import timestamp
from fraud_prevention_pipeline.scorecard import current

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer

model = current()


@transformer
def score_payments(payments: list[dict], *args, **kwargs) -> list[dict]:
    """The broadcast value `review_cost` replaces the model's own while the stream runs.

    Kafka takes the key of a message from its metadata. With the card as the key, whoever
    reads the scored payments gets those of one card in order.
    """
    payments = [payment for payment in payments if "refused" not in payment]
    if not payments:
        return []
    review_cost = float(kwargs.get("broadcast", {}).get("review_cost", model.review_cost))
    now = timestamp(time() * 1000)
    probabilities = model.probability(model.points(payments)).round(6).tolist()
    scored = []
    for payment, probability in zip(payments, probabilities, strict=True):
        expected_loss = round(probability * (payment["amount"] + model.fraud_fee), 4)
        decision = {
            "fraud_probability": probability,
            "expected_loss": expected_loss,
            "review_cost": review_cost,
            "is_alert": expected_loss > review_cost,
            "model_version": model.version,
            "event_date": payment["event_time"][:10],
            "scored_at": now,
        }
        scored.append({"data": payment | decision, "metadata": {"key": payment["card_id"]}})
    return scored
