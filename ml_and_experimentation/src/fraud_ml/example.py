"""One card and one attack, step by step: what the stream remembers, computes and decides.

The figure of a payment's path and the notebook take their numbers from this report.
"""

from __future__ import annotations

from math import expm1
from typing import Any

from data_synthesizer.attacks import SCHEMES
from data_synthesizer.payments import GENUINE, Payments
from data_synthesizer.simulation import Simulation
from fraud_ml.files import write_json
from fraud_ml.history import REPLAY
from fraud_ml.paths import REPORTS
from fraud_prevention_pipeline.explanations import sentence
from fraud_prevention_pipeline.features import observe
from fraud_prevention_pipeline.risk import percentage_points
from fraud_prevention_pipeline.scorecard import current

# On day 50, in the second of the two test weeks, somebody buys with the number of this card.
CARD, DAY = 19_999, 50


def example() -> None:
    write_json(REPORTS / "example.json", follow(CARD, DAY))


def follow(card: int, day: int, **parameters: Any) -> dict[str, Any]:
    """A card from the start of the service to its first attack, which ends on `day`.

    `parameters` are those of `Simulation`.
    """
    simulation, model = Simulation(**parameters), current()
    parts = [simulation.payments(one) for one in range(REPLAY.start, day + 1)]
    payments = Payments.concat([part[part.card == card] for part in parts])
    schemes = payments.scheme.tolist()
    profile, before, history, attack = None, None, [], []
    for payment, scheme in zip(payments.messages(simulation.world), schemes, strict=True):
        if scheme != GENUINE and before is None:
            before = _remembered(profile)
        features, profile = observe(profile, payment)
        seen = payment | features
        points = model.points([seen])
        probability = float(model.probability(points)[0])
        if before is None:
            history.append(
                {name: payment[name] for name in ("event_time", "amount", "channel", "city")}
                | {"probability": round(probability, 6)}
            )
        elif scheme != GENUINE:
            exact = model.by_feature(points)[0]
            by_feature = dict(zip(model.features, exact.tolist(), strict=True))
            in_percent = percentage_points(model.base, by_feature)
            attack.append(
                {
                    "scheme": SCHEMES[scheme].name,
                    "payment": payment,
                    "features": features,
                    "points": dict(zip(model.features, exact.round(3).tolist(), strict=True)),
                    "percentage_points": {
                        name: round(value, 2) for name, value in in_percent.items()
                    },
                    "sentences": {name: sentence(name, seen) for name in model.features},
                    "probability": round(probability, 6),
                    "expected_loss": round(probability * (payment["amount"] + model.fraud_fee), 2),
                }
            )
    if not attack:
        raise ValueError(f"Nobody attacked card {card} until day {day}")
    return {
        "base": model.base,
        "fraud_fee": model.fraud_fee,
        "review_cost": model.review_cost,
        "history": history,
        "profile_before": before,
        "attack": attack,
    }


def _remembered(profile: dict[str, Any]) -> dict[str, Any]:
    """The part of a profile that people can read, copied. The next payment changes it."""
    return {
        "payments": profile["payments"],
        "usual_amount": round(expm1(profile["log_amounts"] / profile["payments"]), 2),
        "shops": len(profile["shops"]),
        "devices": list(profile["devices"]),
        "countries": list(profile["countries"]),
        "categories": dict(profile["categories"]),
    }
