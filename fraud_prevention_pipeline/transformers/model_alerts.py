"""Turns the payments worth a review into alerts that say why."""

from fraud_prevention_pipeline.explanations import sentence
from fraud_prevention_pipeline.scorecard import current

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer

model = current()

REASONS = 3
COPIED = (
    "payment_id",
    "event_time",
    "card_id",
    "amount",
    "merchant_id",
    "category",
    "channel",
    "device_id",
    "city",
    "country",
    "fraud_probability",
    "expected_loss",
    "model_version",
)


@transformer
def model_alerts(scored: list[dict], *args, **kwargs) -> list[dict]:
    """The reasons are the features with the most points. The evidence holds all of them."""
    flagged = [message["data"] for message in scored if message["data"]["is_alert"]]
    if not flagged:
        return []
    alerts = []
    for payment, points in zip(flagged, model.by_feature(model.points(flagged)), strict=True):
        by_feature = dict(zip(model.features, points.round(3).tolist(), strict=True))
        strongest = sorted(by_feature, key=by_feature.__getitem__, reverse=True)[:REASONS]
        alert = {name: payment[name] for name in COPIED} | {
            "alert_id": f"model:{payment['payment_id']}",
            "detector": "model",
            "reasons": "; ".join(sentence(name, payment) for name in strongest),
            "evidence": {
                "base": model.base,
                "points": by_feature,
                "values": {name: payment[name] for name in model.features},
            },
        }
        alerts.append({"data": alert, "metadata": {"key": payment["card_id"]}})
    return alerts
