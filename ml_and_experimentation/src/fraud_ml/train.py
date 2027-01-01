"""Trains the scorecard on simulated days and measures it on the days that follow.

The same run writes the two checks that analysts see beside a score (`fraud_ml.checks`).
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

import numpy as np
import polars as pl

from data_synthesizer.attacks import CARD_TESTING, SCHEMES
from data_synthesizer.payments import GENUINE, Payments
from data_synthesizer.reports import LONGEST_DAYS
from data_synthesizer.rhythm import DAY_MS, day_start
from data_synthesizer.simulation import LIVE_DAY, MINUTE_MS, Simulation
from fraud_ml import paths
from fraud_ml.checks import write_checks
from fraud_ml.costs import CostPolicy
from fraud_ml.evaluate import average_precision, curve, evaluate, reliability
from fraud_ml.export import card, dumps
from fraud_ml.files import write, write_json
from fraud_ml.history import TEST, TRAIN, USUAL, VALIDATION, Days, pick, table
from fraud_ml.labels import review
from fraud_ml.recipes import (
    Predict,
    boosted_trees,
    logistic_regression,
    read,
    scorecard,
    thin,
)
from fraud_prevention_pipeline.blocks import block
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.risk import LEVELS
from fraud_prevention_pipeline.scorecard import Scorecard

VERSION = "2.0.0"
REVIEW_COSTS = (1, 2, 3, 5, 8, 12, 20, 30, 50)
WEEK, SETTLED = 7, (1, 3, 7)  # days
CARD_AGES = {"first day": (0.0, 1.0), "first week": (1.0, 7.0), "later": (7.0, np.inf)}
EXAMPLES = 2  # cards per scheme in the samples
BOT_PAYMENTS, OTHER_DEVICES = 6, 20


def train() -> None:
    policy, simulation = CostPolicy(), Simulation()
    rows = table()
    training, validation, test = (pick(rows, days) for days in (TRAIN, VALIDATION, TEST))

    reviewed = review(training)
    model = scorecard(*thin(training, reviewed.labels))
    content = card(
        model,
        pick(rows, USUAL).rows,
        name="fraud-scorecard",
        version=VERSION,
        policy={"review_cost": policy.review_cost, "fraud_fee": policy.fraud_fee},
        simulation=simulation.parameters,
        trained_on={"days": [TRAIN.start, TRAIN.stop - 1], **training.summary()},
    )
    predict = read(Scorecard(content))
    candidates = {
        "logistic_regression": logistic_regression(*thin(training, reviewed.labels)),
        "boosted_trees": boosted_trees(*thin(training, reviewed.labels)),
        "scorecard": predict,
    }
    report: dict[str, Any] = {
        "version": VERSION,
        "simulation": simulation.parameters,
        "policy": content["policy"],
        "days": {
            name: {"first": days.start, "last": days.stop - 1, **pick(rows, days).summary()}
            for name, days in (("train", TRAIN), ("validation", VALIDATION), ("test", TEST))
        },
        "labels": reviewed.summary(training)
        | {"boosted_trees": label_quality(training, test, reviewed.labels)},
        "report_delay": report_delay(training),
        "candidates": {
            name: measure(candidate, validation, test, policy)
            for name, candidate in candidates.items()
        },
    }
    probability = predict(test.rows)
    alerts = policy.alerts(probability, test.amount)
    report |= {
        "levels": by_level(test, probability, policy),
        "schemes": by_scheme(test, alerts),
        "card_ages": false_alerts(card_ages(test), test, alerts),
        "places": false_alerts(places(simulation, test), test, alerts),
        "review_costs": [at_review_cost(test, probability, cost) for cost in REVIEW_COSTS],
        "importance": importance(content),
    }
    result = report["candidates"]["scorecard"]["test"]
    facts = ("average_precision", "average_precision_95", "precision", "recall", "alerts")
    content["tested_on"] = (
        report["days"]["test"]
        | {"first_day": _date(TEST.start), "last_day": _date(TEST.stop - 1)}
        | {name: result[name] for name in facts}
        | {"against_reports": against_reports(test, alerts)}
    )

    write(paths.SCORECARD, dumps({name: content[name] for name in _ordered(content)}))
    write_json(paths.REPORTS / "model.json", report)
    written = Scorecard.load(paths.SCORECARD)
    write_checks(model, written, reviewed.labels, training, validation, test, policy)
    write_samples(simulation, rows, predict)
    print(json.dumps(content["tested_on"], indent=2))


def _date(day: int) -> str:
    """The date on which a simulated day begins."""
    return str(np.datetime64(day_start(day), "ms").astype("datetime64[D]"))


def _ordered(content: dict[str, Any]) -> list[str]:
    """The long table of terms goes last."""
    return sorted(content, key=lambda name: name == "terms")


def measure(predict: Predict, validation: Days, test: Days, policy: CostPolicy) -> dict[str, Any]:
    """The candidate on the test days, with the same rule for every candidate."""
    ranked = average_precision(validation.is_fraud, predict(validation.rows))
    probability = predict(test.rows)
    return {
        "validation_average_precision": round(float(ranked[0]), 4),
        "test": evaluate(
            test.is_fraud,
            test.amount,
            probability,
            policy.alerts(probability, test.amount),
            policy,
            test.rows["card"].to_numpy(),
        ),
        "reliability": reliability(test.is_fraud, probability),
        "precision_recall": curve(test.is_fraud, probability),
    }


def by_level(test: Days, probability: np.ndarray, policy: CostPolicy) -> dict[str, dict[str, int]]:
    """Payments, frauds and alerts for each of the three levels that people see.

    `caught` are the frauds with an alert. An alert pays off at every level, so the euros that
    the caught ones would have cost should exceed those of the reviews.
    """
    alerts = policy.alerts(probability, test.amount)
    place = np.digitize(probability, [level.start for level in LEVELS[1:]])
    found = {}
    for number, level in enumerate(LEVELS):
        here = place == number
        caught = here & alerts & test.is_fraud
        found[level.name] = {
            "payments": int(here.sum()),
            "fraud": int((here & test.is_fraud).sum()),
            "alerts": int((here & alerts).sum()),
            "caught": int(caught.sum()),
            "euros_saved": round(float((test.amount[caught] + policy.fraud_fee).sum())),
            "euros_for_reviews": round(float((here & alerts).sum() * policy.review_cost)),
        }
    return found


def label_quality(training: Days, test: Days, reviewed: np.ndarray) -> dict[str, float]:
    """Average precision of the same model on three kinds of labels."""
    kinds = {
        "truth": training.is_fraud,
        "reports": training.reported(),
        "reports_after_review": reviewed,
    }
    return {
        name: round(
            float(
                average_precision(test.is_fraud, boosted_trees(*thin(training, labels))(test.rows))[
                    0
                ]
            ),
            4,
        )
        for name, labels in kinds.items()
    }


def report_delay(days: Days) -> dict[str, list]:
    """Share of the frauds that the bank knows some days after the payment."""
    fraud = days.rows.filter(pl.col("scheme") != GENUINE)
    waited = ((fraud["reported_ms"] - fraud["time_ms"]) / DAY_MS).to_numpy()
    grid = [0.125, 0.25, 0.5, *range(1, LONGEST_DAYS + 1)]
    known = [round(float(np.mean(waited <= day)), 4) for day in grid]  # never: NaN, so False
    return {"days": grid, "known": known}


def against_reports(test: Days, alerts: np.ndarray) -> dict[str, dict[str, float]]:
    """Precision and recall as the dashboard measures them, which does not know the truth.

    It takes a week of payments and counts the fraud reported until some days after its end.
    """
    day, found = test.rows["day"].to_numpy(), {}
    for settled in SETTLED:
        flagged = reported = caught = 0
        for start in TEST[::WEEK]:
            week = (day >= start) & (day < start + WEEK)
            known = week & test.reported(by_day=start + WEEK + settled)
            flagged += int((week & alerts).sum())
            reported += int(known.sum())
            caught += int((known & alerts).sum())
        found[str(settled)] = {
            "precision": round(caught / flagged, 4),
            "recall": round(caught / reported, 4),
        }
    return found


def by_scheme(test: Days, alerts: np.ndarray) -> list[dict[str, Any]]:
    """Recall per kind of fraud, by payments and by attacks with at least one alert."""
    scheme, attack = test.rows["scheme"].to_numpy(), test.rows["attack"].to_numpy()
    found = []
    for number in np.unique(scheme[scheme != GENUINE]).tolist():
        rows = scheme == number
        attacks = np.unique(attack[rows])
        found.append(
            {
                "scheme": SCHEMES[number].name,
                "payments": int(rows.sum()),
                "recall": round(float(alerts[rows].mean()), 4),
                "attacks": len(attacks),
                "attacks_noticed": len(np.unique(attack[rows & alerts])),
                "euros": round(float(test.amount[rows].sum())),
                "euros_stopped": round(float(test.amount[rows & alerts].sum())),
            }
        )
    return found


def false_alerts(
    groups: dict[str, np.ndarray], test: Days, alerts: np.ndarray
) -> list[dict[str, Any]]:
    """Share of the genuine payments of each group that raise an alert."""
    genuine = ~test.is_fraud
    return [
        {
            "group": name,
            "payments": int((genuine & rows).sum()),
            "false_alert_rate": float(f"{alerts[genuine & rows].mean():.4g}"),
        }
        for name, rows in groups.items()
    ]


def card_ages(test: Days) -> dict[str, np.ndarray]:
    """A new card has no habits to compare with."""
    age = test.rows["history_days"].to_numpy()
    return {name: (age >= low) & (age < high) for name, (low, high) in CARD_AGES.items()}


def places(simulation: Simulation, test: Days) -> dict[str, np.ndarray]:
    """Payments in shops at home, in shops on a trip abroad, and online."""
    day, card = test.rows["day"].to_numpy(), test.rows["card"].to_numpy()
    travels = np.zeros(len(test), bool)
    for today in TEST:
        rows = day == today
        travels[rows] = simulation.world.trip(today)[card[rows]] >= 0
    online = test.rows["channel"].to_numpy() == "online"
    return {"at home": ~online & ~travels, "abroad": ~online & travels, "online": online}


def at_review_cost(test: Days, probability: np.ndarray, cost: float) -> dict[str, float]:
    """What the slider in the dashboard does."""
    alerts = CostPolicy(review_cost=cost).alerts(probability, test.amount)
    caught = alerts & test.is_fraud
    return {
        "review_cost": cost,
        "alerts_per_day": round(alerts.sum() / len(TEST), 1),
        "precision": round(float(caught.sum() / alerts.sum()), 4),
        "recall": round(float(caught.sum() / test.is_fraud.sum()), 4),
        "euros_stopped": round(
            float(test.amount[caught].sum() / test.amount[test.is_fraud].sum()), 4
        ),
    }


def importance(content: dict[str, Any]) -> list[dict[str, Any]]:
    """Mean distance of each term's points from zero, the largest first."""
    found = []
    for term in content["terms"]:
        names = [axis["feature"] for axis in term["axes"]]
        found.append({"features": names, "points": round(term["importance"], 4)})
    return sorted(found, key=lambda term: -term["points"])


def write_samples(simulation: Simulation, rows: pl.DataFrame, predict: Predict) -> None:
    """Whole histories of a few cards, with the features and scores of the training code.

    The pipeline's tests replay them. A change to a feature that the scorecard was not
    trained with fails there.
    """
    short = rows.group_by("card").agg(
        pl.len().alias("payments"), pl.col("scheme").max(), pl.col("country_days").min()
    )
    short = short.filter(pl.col("payments").is_between(8, 24)).sort("card")
    cards = short.group_by("scheme", maintain_order=True).head(EXAMPLES)["card"].sort().to_list()
    picked = rows.filter(pl.col("card").is_in(cards)).sort("time_ms", "number")
    golden = {
        f"{number:016x}": features | {"fraud_probability": score}
        for number, features, score in zip(
            picked["number"].to_list(),
            picked.select(FEATURES).to_dicts(),
            predict(picked).round(6).tolist(),
            strict=True,
        )
    }
    parts = [simulation.payments(day) for day in range(LIVE_DAY)]
    payments = Payments.concat([part[np.isin(part.card, cards)] for part in parts]).in_order()
    write(paths.PAYMENTS, _lines(from_kafka(payments.messages(simulation.world))))
    body = ",\n".join(f"  {json.dumps(name)}: {json.dumps(row)}" for name, row in golden.items())
    write(paths.GOLDEN, "{\n" + body + "\n}\n")
    write(paths.DEVICES, _lines(device_payments(simulation)))


def device_payments(simulation: Simulation) -> list[dict[str, Any]]:
    """Two hours on the devices around a bot, as `payments_by_device` sends them."""
    for day in TEST:
        payments = simulation.payments(day)
        tests = payments[payments.scheme == CARD_TESTING]
        if len(tests) >= BOT_PAYMENTS:
            break
    begins = tests.time_ms.min() - 30 * MINUTE_MS
    near = (payments.time_ms >= begins) & (payments.time_ms < begins + 120 * MINUTE_MS)
    others = np.unique(payments.device[near & (payments.device != 0)])[:OTHER_DEVICES]
    devices = np.append(others, np.unique(tests.device))
    picked = payments[near & np.isin(payments.device, devices)]
    seen = block("card_features")(from_kafka(picked.messages(simulation.world)), state={})
    return [
        message["data"] for message in block("payments_by_device")(block("score_payments")(seen))
    ]


def from_kafka(messages: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Payments as the source of the stream hands them over."""
    fixed = {"partition": 0, "time": 1_798_279_200_123, "topic": "payments"}
    return [
        {"data": message, "metadata": {"key": message["card_id"], "offset": offset} | fixed}
        for offset, message in enumerate(messages)
    ]


def _lines(messages: list[dict[str, Any]]) -> str:
    return "".join(json.dumps(message) + "\n" for message in messages)
