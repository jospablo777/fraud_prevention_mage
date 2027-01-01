"""Compares the fraud that cardholders have reported with what is usual so soon after it.

Labels that come late are one of the problems that make the detection of fraud hard: Dal Pozzolo
et al. (2018), Credit Card Fraud Detection: A Realistic Modeling and a Novel Learning Strategy,
https://doi.org/10.1109/TNNLS.2017.2736643. docs/decisions.md derives the two statistics.
"""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.monitoring import measured
from fraud_prevention_pipeline.stores import database, lake, query

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

# One day shows a large change at once. A small one needs the thefts of a week.
WINDOWS = (1, 2, 3, 5, 7)

# Standard deviations of chance. Two statistics in five windows reached 2.7 on 84 calm days
# of four banks.
FURTHEST = 3.5


@transformer
def count_reports(days: pd.DataFrame, facts: dict, *args, **kwargs) -> pd.DataFrame:
    """Compares the cards with reported fraud with the usual number so soon after the payment.

    At the simulated bank, four in ten thefts are unknown on the day after. The table
    `usual_reports.parquet` has the usual number for each age of a payment, so that nobody has
    to wait for the rest.

    `reports`/`total` is the number of cards as a multiple of the usual one, `reports`/`share`
    the part of them for which the scorecard had raised an alert. A verdict uses the window
    that is furthest from the usual value. `found` counts the cards of each payment day.

    The usual values come from a few hundred cards of the reference and have a chance of their
    own. Both comparisons count it, as a test of two samples does.
    """
    cards, payments = _reported_cards(days)
    usual = pd.read_parquet(f"{facts['folder']}/usual_reports.parquet").set_index("age")
    longest = min(max(WINDOWS), len(usual))  # A reference of one week knows five ages.
    rows = []
    for day in days.day:
        ages = [age for age in range(longest) if day - pd.Timedelta(days=age) in payments]
        paid = np.array([payments[day - pd.Timedelta(days=age)] for age in ages])
        expected = paid * (usual.alerted + usual.missed).to_numpy()[ages]
        known = cards[cards.told_on <= day]
        table = pd.DataFrame(
            {
                "alerted": [_on(known[known.alerted], day, age) for age in ages],
                "total": [_on(known, day, age) for age in ages],
                "usual_alerted": paid * usual.alerted.to_numpy()[ages],
                "usual": expected,
                "behind": expected * usual.cards.to_numpy()[ages],
            },
            index=ages,
        )
        sums = [table[table.index < window].sum() for window in WINDOWS]
        rows += [_total(day, sums), _share(day, sums)]
    return measured([*rows, *_per_payment_day(cards, payments, usual)])


def _on(cards: pd.DataFrame, day: pd.Timestamp, age: int) -> int:
    return int((cards.day == day - pd.Timedelta(days=age)).sum())


def _chance(now: float, sums: pd.Series) -> float:
    """One over the number of cards, `now` and in the reference.

    The ages of a window have about the same number of cards behind them, so their mean counts.
    """
    return 1 / now + sums.usual / sums.behind


def _total(day: pd.Timestamp, sums: list[pd.Series]) -> dict:
    """The number of cards varies like any count of rare events: by its square root."""
    spread = [np.sqrt(_chance(one.usual, one)) for one in sums]
    distance = [(one.total / one.usual - 1) / s for one, s in zip(sums, spread, strict=True)]
    best = int(np.argmax(np.abs(distance)))
    chance = FURTHEST * spread[best]
    return {
        "day": day,
        "monitor": "reports",
        "subject": "total",
        "value": sums[best].total / sums[best].usual,
        "usual": 1,
        "low": 1 - chance,
        "high": 1 + chance,
        "detail": {
            "days": WINDOWS[best],
            "cards": int(sums[best].total),
            "usual": round(sums[best].usual, 1),
            "deviations": round(distance[best], 2),
        },
    }


def _share(day: pd.Timestamp, sums: list[pd.Series]) -> dict:
    """Of `total` cards, each had an alert with the usual probability. That is a binomial."""
    usual = [one.usual_alerted / one.usual for one in sums]
    spread = [
        np.sqrt(p * (1 - p) * _chance(max(one.total, 1), one))
        for p, one in zip(usual, sums, strict=True)
    ]
    value = [
        one.alerted / one.total if one.total else p for p, one in zip(usual, sums, strict=True)
    ]
    distance = [(v - p) / s for v, p, s in zip(value, usual, spread, strict=True)]
    best = int(np.argmax(np.abs(distance)))
    return {
        "day": day,
        "monitor": "reports",
        "subject": "share",
        "value": value[best],
        "usual": usual[best],
        "low": usual[best] - FURTHEST * spread[best],
        "high": usual[best] + FURTHEST * spread[best],
        "detail": {
            "days": WINDOWS[best],
            "cards": int(sums[best].total),
            "alerted": int(sums[best].alerted),
            "deviations": round(distance[best], 2),
        },
    }


def _per_payment_day(cards: pd.DataFrame, payments: dict, usual: pd.DataFrame) -> list[dict]:
    """For the chart: what is known today about the fraud of each day."""
    today = max(payments)
    rows = []
    for day, paid in payments.items():
        age = min((today - day).days, len(usual) - 1)
        for subject, found in (("alerted", cards.alerted), ("missed", ~cards.alerted)):
            known = found & (cards.day == day) & (cards.told_on <= today)
            rows.append(
                {
                    "day": day,
                    "monitor": "found",
                    "subject": subject,
                    "value": int(known.sum()),
                    "usual": paid * usual[subject].to_numpy()[age],
                    "detail": {"age": age},
                }
            )
    return rows


def _reported_cards(days: pd.DataFrame) -> tuple[pd.DataFrame, dict[pd.Timestamp, int]]:
    """One row per card and day with reported fraud, and the payments of each day."""
    with database() as connection:
        reports = query(connection, "SELECT payment_id, reported_at FROM fraud_reports", {})
    payments = lake()
    payments.register("reports", reports)
    counts = payments.execute("FROM full_days() ORDER BY day").df()
    cards = payments.execute(
        """
        SELECT p.day::TIMESTAMP AS day, p.card_id, bool_or(p.is_alert) AS alerted,
            bank_day(min(r.reported_at))::TIMESTAMP AS told_on
        FROM scored($first, $last) AS p
        JOIN reports AS r USING (payment_id)
        GROUP BY ALL
        """,
        {"first": counts.day.min().date(), "last": counts.day.max().date()},
    ).df()
    recent = counts[counts.day >= days.day.min() - pd.Timedelta(days=max(WINDOWS))]
    return cards, dict(zip(recent.day, recent.payments, strict=True))


@test
def compares_every_day(measures: pd.DataFrame, *args) -> None:
    compared = measures[measures.monitor == "reports"].groupby("day").subject.nunique()
    assert (compared == 2).all(), f"Comparisons per day: {compared.to_dict()}"
