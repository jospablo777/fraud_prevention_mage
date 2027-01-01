"""How far the results of `train` carry, and where they come from.

Other banks, harder fraud, fraud that nobody has seen, a stream that starts empty, fewer
features, and other limits for the rule on devices.
"""

from __future__ import annotations

import json
from typing import Any

import numpy as np
import polars as pl

from data_synthesizer.attacks import CARD_TESTING, REMOTE_ACCESS, SCHEMES
from data_synthesizer.payments import Payments
from data_synthesizer.rhythm import day_start
from data_synthesizer.simulation import Incident, Simulation
from fraud_ml import paths
from fraud_ml.costs import CostPolicy
from fraud_ml.evaluate import average_precision
from fraud_ml.files import write_json
from fraud_ml.history import REPLAY, TEST, TRAIN, USUAL, VALIDATION, Days, pick, table
from fraud_ml.recipes import Predict, boosted_trees, read, thin
from fraud_prevention_pipeline.blocks import block
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.scorecard import Scorecard

BANKS = (1, 2, 3, 4)  # seeds. The scorecard was trained at the first
IMITATION = (0.0, 0.2, 0.3, 0.35, 0.4, 0.5, 0.75, 1.0)
CARD_LIMITS = range(2, 11)
# Each group is added to the ones before it. The first needs no memory of the card.
GROUPS = {
    "payment": ("amount", "channel", "category"),
    "pace": (
        "payments_1h",
        "payments_24h",
        "small_payments_1h",
        "same_amount_1h",
        "spent_24h",
        "minutes_since_last",
    ),
    "habits": ("times_usual_amount", "category_share", "hour_share", "history_days"),
    "relations": ("shop_days", "device_days", "country_days", "travel_kmh"),
}
# Lengths of the replay to compare, in days before the first test day.
REPLAYS = range(7, VALIDATION.stop + 1, 7)


def study() -> None:
    predict = read(Scorecard.load(paths.SCORECARD))
    usual = Simulation().imitation
    difficulty, banks = [], []
    for seed in BANKS:
        for imitation in sorted({*IMITATION, usual}):
            rows = table(seed=seed, imitation=imitation)
            training, test = pick(rows, TRAIN), pick(rows, TEST)
            retrained = boosted_trees(*_with_truth(training))
            difficulty.append(
                {
                    "bank": seed,
                    "imitation": imitation,
                    "retrained": ranking(retrained, test),
                    "scorecard": ranking(predict, test),
                }
            )
            print(difficulty[-1])
            if imitation == usual:
                banks.append({"bank": seed, **outcome(predict, test)})
    report = {
        "usual_imitation": usual,
        "difficulty": difficulty,
        "banks": banks,
        "feature_groups": feature_groups(),
        "unseen_scheme": unseen_scheme(predict),
        "cold_start": cold_start(predict),
        "card_testing": card_testing(),
    }
    write_json(paths.REPORTS / "study.json", report)
    print(json.dumps({name: report[name] for name in ("banks", "unseen_scheme")}, indent=2))


def ranking(predict: Predict, test: Days) -> float:
    return round(float(average_precision(test.is_fraud, predict(test.rows))[0]), 4)


def outcome(predict: Predict, test: Days) -> dict[str, float]:
    """What the alerts of the scorecard achieve."""
    policy, fraud = CostPolicy(), test.is_fraud
    probability = predict(test.rows)
    alerts = policy.alerts(probability, test.amount)
    cost = policy.losses(fraud, test.amount, alerts).sum()
    without = policy.losses(fraud, test.amount, np.zeros(len(test), bool)).sum()
    return {
        "average_precision": round(float(average_precision(fraud, probability)[0]), 4),
        "alerts_per_day": round(alerts.sum() / test.rows["day"].n_unique(), 1),
        "precision": round(float((alerts & fraud).sum() / alerts.sum()), 4),
        "recall": round(float((alerts & fraud).sum() / fraud.sum()), 4),
        "cost_saved": round(float(1 - cost / without), 4),
    }


def feature_groups() -> list[dict[str, Any]]:
    """The same model with more and more of the features."""
    rows, known, found = table(), set(), []
    for group, features in GROUPS.items():
        known |= set(features)
        hidden = rows.with_columns(
            pl.lit(None, pl.Float64).alias(name) for name in FEATURES if name not in known
        )
        model = boosted_trees(*_with_truth(pick(hidden, TRAIN)))
        found.append({"added": group, **outcome(model, pick(hidden, TEST))})
    return found


def unseen_scheme(predict: Predict) -> dict[str, Any]:
    """A day with 300 attacks through the cardholders' own phones, which no training had."""
    day = TEST.start + 3
    rows = table(incidents=[Incident("remote_access", day_start(day), attacks=300, minutes=1440)])
    test = pick(rows, range(day, day + 2))
    alerts = CostPolicy().alerts(predict(test.rows), test.amount)
    scheme = test.rows["scheme"].to_numpy()
    unseen, known = scheme == REMOTE_ACCESS, test.is_fraud & (scheme != REMOTE_ACCESS)
    return {
        "scheme": SCHEMES[REMOTE_ACCESS].name,
        "payments": int(unseen.sum()),
        "recall": round(float(alerts[unseen].mean()), 4),
        "euros": round(float(test.amount[unseen].sum())),
        "euros_stopped": round(float(test.amount[unseen & alerts].sum())),
        "recall_of_known_schemes_on_those_days": round(float(alerts[known].mean()), 4),
    }


def cold_start(predict: Predict) -> dict[str, Any]:
    """The replay at the start of the service, whose stream has met no card before.

    `alerts` compares the same recipe trained with and without the first simulated days.
    `replays` scores the same week after replays of different length.
    """
    rows, replayed = table(), table(first=REPLAY.start)
    models = {
        "trained_on_full_profiles": boosted_trees(*_with_truth(pick(rows, USUAL))),
        "trained_from_the_first_day": boosted_trees(*_with_truth(pick(rows, TRAIN))),
        "scorecard": predict,
    }
    report: dict[str, Any] = {"days": list(REPLAY), "fraud": [], "alerts": {}, "caught": {}}
    policy, days = CostPolicy(), [pick(replayed, range(day, day + 1)) for day in REPLAY]
    report["fraud"] = [int(day.is_fraud.sum()) for day in days]
    for name, model in models.items():
        alerts = [policy.alerts(model(day.rows), day.amount) for day in days]
        report["alerts"][name] = [int(found.sum()) for found in alerts]
        report["caught"][name] = [
            int((found & day.is_fraud).sum()) for found, day in zip(alerts, days, strict=True)
        ]
    week = range(TEST.start, TEST.start + 7)
    report["replays"] = [
        {"days": days, **outcome(predict, pick(table(first=TEST.start - days), week))}
        for days in REPLAYS
    ]
    return report


def _with_truth(days: Days) -> tuple[pl.DataFrame, np.ndarray, np.ndarray]:
    return thin(days, days.is_fraud)


def card_testing() -> list[dict[str, Any]]:
    """The rule on devices with other limits, run with the code of the stream's block.

    `recall` counts all payments of bots. Some hide their device, and the rule cannot see
    those. `recall_with_device` leaves them out.
    """
    simulation = Simulation()
    payments = Payments.concat([simulation.payments(day) for day in TEST])
    of_bots = int((payments.scheme == CARD_TESTING).sum())
    payments = payments[payments.device != 0]
    messages = [
        message | {"fraud_probability": 0.0, "expected_loss": 0.0, "model_version": ""}
        for message in payments.messages(simulation.world)
    ]
    tests = payments.scheme == CARD_TESTING
    numbers = [message["payment_id"] for message in messages]
    results = []
    rule = block("card_testing")
    for limit in CARD_LIMITS:
        rule.__globals__["CARDS"] = limit
        alerts = rule(messages, state={}, timers={}, fired={}, watermark=0)
        flagged = np.isin(numbers, [alert["data"]["payment_id"] for alert in alerts])
        bots = np.unique(payments.device[tests])
        results.append(
            {
                "cards": limit,
                "alerts": int(flagged.sum()),
                "precision": round(float(payments.is_fraud[flagged].mean()), 4),
                "recall": round(float(flagged[tests].sum() / of_bots), 4),
                "recall_with_device": round(float(flagged[tests].mean()), 4),
                "bots": len(bots),
                "bots_found": int(np.isin(bots, payments.device[flagged]).sum()),
            }
        )
    return results
