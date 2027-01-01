"""Compares the fraud of the last week with that of the reference, by the points it got."""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.explanations import sentence
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.monitoring import measured, per_theft
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import SCORE, database, lake, query

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

DAYS = 7
FURTHEST = 3.5  # standard deviations of chance, as in `count_reports`
EXAMPLES = 8


@transformer
def explain_fraud(days: pd.DataFrame, facts: dict, *args, **kwargs) -> pd.DataFrame:
    """The mean points of the reported thefts per feature, and the largest missed payments.

    A feature with fewer points than before is one that the thieves no longer give away.
    """
    card = current()
    fraud = _reported_payments(days)
    columns = {name: fraud[name].to_numpy() for name in FEATURES}
    points = card.by_feature(card.points(columns))
    rows = []
    for day in days.day:
        week = fraud.day.between(day - pd.Timedelta(days=DAYS - 1), day)
        known = (week & (fraud.told_on <= day)).to_numpy()
        if not known.any():
            continue
        thefts = per_theft(points[known], fraud[known])
        for name, now in zip(FEATURES, thefts.mean(axis=0), strict=True):
            then = facts["fraud_points"][name]
            chance = then["deviation"] * np.sqrt(1 / len(thefts) + 1 / facts["thefts"])
            rows.append(
                {
                    "day": day,
                    "monitor": "fraud_points",
                    "subject": name,
                    "value": now,
                    "usual": then["mean"],
                    "low": then["mean"] - FURTHEST * chance,
                    "high": then["mean"] + FURTHEST * chance,
                    "detail": {"thefts": len(thefts)},
                }
            )
        missed = known & ~fraud.is_alert.to_numpy()
        rows.append(
            {
                "day": day,
                "monitor": "missed",
                "subject": "examples",
                "value": int(missed.sum()),
                "detail": {"payments": _examples(fraud[missed], points[missed])},
            }
        )
    return measured(rows)


def _reported_payments(days: pd.DataFrame) -> pd.DataFrame:
    with database() as connection:
        reports = query(connection, "SELECT payment_id, reported_at FROM fraud_reports", {})
    payments = lake()
    payments.register("reports", reports)
    return payments.execute(
        f"""
        SELECT p.day::TIMESTAMP AS day, bank_day(r.reported_at)::TIMESTAMP AS told_on,
            payment_id, event_time, card_id, merchant_id, is_alert, {SCORE}, {", ".join(FEATURES)}
        FROM scored($first, $last) AS p
        JOIN reports AS r USING (payment_id)
        ORDER BY event_time, payment_id
        """,
        {"first": (days.day.min() - pd.Timedelta(days=DAYS)).date(), "last": days.day.max().date()},
    ).df()


def _examples(missed: pd.DataFrame, points: np.ndarray) -> list[dict]:
    """The largest payment of each card, with what raised and what lowered its score."""
    missed = missed.reset_index(drop=True).sort_values("amount", ascending=False)
    rows = []
    for number, payment in missed.drop_duplicates("card_id").head(EXAMPLES).iterrows():
        values = {name: None if pd.isna(payment[name]) else payment[name] for name in FEATURES}
        order = np.argsort(points[number])
        rows.append(
            {
                "payment_id": payment.payment_id,
                "event_time": payment.event_time.isoformat(),
                "card_id": payment.card_id,
                "amount": payment.amount,
                "probability": round(payment[SCORE], 6),
                "reasons": [
                    {
                        "feature": FEATURES[place],
                        "points": round(float(points[number, place]), 2),
                        "text": sentence(FEATURES[place], values),
                    }
                    for place in (*order[:3], *order[::-1][:3])
                ],
            }
        )
    return rows


@test
def compares_every_feature(measures: pd.DataFrame, *args) -> None:
    compared = measures[measures.monitor == "fraud_points"].groupby("day").subject.nunique()
    assert (compared == len(FEATURES)).all(), f"Features per day: {compared.to_dict()}"
