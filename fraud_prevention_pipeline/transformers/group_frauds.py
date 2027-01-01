"""Finds groups among the payments that cardholders reported as fraud.

Six groups are few enough to remember. In a test with 42 simulated days, groups found in the
first half put the payments of the second half together in nearly the same way as groups found
there (adjusted Rand index 0.8 to 0.9). Groups of the points of the scorecard did not tell the
kinds of theft apart, so the details themselves are compared.
"""

import numpy as np
import pandas as pd
from scipy.optimize import linear_sum_assignment
from scipy.spatial.distance import cdist
from scipy.stats import poisson
from sklearn.cluster import KMeans

from fraud_prevention_pipeline.analysis import fact
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.patterns import match, nearest, numbers, points
from fraud_prevention_pipeline.stores import NUMBERS, database

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

GROUPS = 6
REACH = 0.95  # the part of a group that lies within its reach
DAYS_SHOWN = 21  # of reports. Those of older payments that came earlier are not all known.
SURPRISE = 0.01  # the chance of so many new thefts in a week without any growth
EXAMPLES = 4


@transformer
def group_frauds(
    days: pd.DataFrame, payments: pd.DataFrame, closed: pd.DataFrame, *args, **kwargs
) -> dict:
    """Six groups, each with what sets it apart, its trend, its closed alerts and some examples.

    The groups are found anew every day. Each keeps the number of the earlier group that is the
    closest to it, so the pattern of a case stays the same one.
    """
    usual, fraud = payments[payments.is_sampled], payments[payments.is_reported]
    table = numbers(_columns(usual))
    mean, deviation = table.mean(axis=0), table.std(axis=0)
    deviation[deviation < 1e-3] = 1  # A detail that never changes tells no groups apart.
    place = points(_columns(fraud), mean, deviation)
    found = KMeans(GROUPS, n_init=10, random_state=0).fit(place)
    groups = []
    everything, distance = nearest(
        points(_columns(payments), mean, deviation), found.cluster_centers_
    )
    for number, center in zip(_numbers(found.cluster_centers_), range(GROUPS), strict=True):
        rows = fraud[found.labels_ == center]
        far = distance[payments.is_reported.to_numpy()][found.labels_ == center]
        reach = float(np.quantile(far, REACH))
        alike = payments[(everything == center) & (distance <= reach)]
        groups.append(
            {
                "number": number,
                "center": found.cluster_centers_[center].round(4).tolist(),
                "reach": round(reach, 4),
                "payments": len(rows),
                "cards": int(rows.card_id.nunique()),
                "amount": round(float(rows.amount.sum()), 2),
                "with_alert": int(rows.is_alert.sum()),
                "alike": round(float(alike.weight.sum())),
                "fraud_alike": int(alike.is_reported.sum()),
                **_description(rows, usual),
                **_trend(rows, days.day.max()),
                "examples": rows.iloc[np.argsort(far)]
                .drop_duplicates("card_id")
                .payment_id.head(EXAMPLES)
                .tolist(),
            }
        )
    _tell_apart(groups)
    groups.sort(key=lambda one: -one["payments"])
    patterns = {
        "fraud": len(fraud),
        "mean": mean.round(5).tolist(),
        "deviation": deviation.round(5).tolist(),
        "groups": groups,
    }
    _count_closed(closed, patterns)
    return {"patterns": patterns}


def _columns(rows: pd.DataFrame) -> dict[str, np.ndarray]:
    return {name: rows[name].to_numpy() for name in FEATURES}


def _numbers(centers: np.ndarray) -> list[int]:
    """1 to 6, as the closest groups of the last run were called."""
    with database() as connection:
        before = fact(connection, "patterns")
    if not before:
        return list(range(1, len(centers) + 1))
    then = np.array([one["center"] for one in before["groups"]])
    _, closest = linear_sum_assignment(cdist(centers, then))
    return [before["groups"][place]["number"] for place in closest]


def _description(rows: pd.DataFrame, usual: pd.DataFrame) -> dict:
    """The median payment of the group beside the median of all payments."""
    typical = {name: _or_none(rows[name].median()) for name in NUMBERS}
    new_country = float((rows.country_days < 1).mean())
    channels = rows.channel.value_counts(normalize=True)
    times = typical["times_usual_amount"]
    if typical["small_payments_1h"] >= 2:
        what = "Many tiny payments"
    elif typical["payments_1h"] >= 3:
        what = "Many payments in an hour"
    elif times >= 3:
        what = "Large payments"
    elif times <= 0.5:
        what = "Small payments"
    else:
        what = "Payments of usual size"
    return {
        "name": f"{what} {'in a new country' if new_country >= 0.5 else 'at home'}",
        "typical": typical,
        "usual": {name: _or_none(usual[name].median()) for name in NUMBERS},
        "new_country": round(new_country, 3),
        "channels": channels.round(3).to_dict(),
        "categories": rows.category.value_counts(normalize=True).head(3).round(3).to_dict(),
    }


def _trend(rows: pd.DataFrame, last_day: pd.Timestamp) -> dict:
    """New thefts by the day of their first report. One card is one theft."""
    told = rows.groupby("card_id").reported_at.min().dt.tz_localize(None).dt.normalize()
    ago = (last_day - told).dt.days
    per_day = np.bincount(ago[ago.between(0, DAYS_SHOWN - 1)], minlength=DAYS_SHOWN)[::-1]
    now, before = int(per_day[-7:].sum()), float(per_day[:-7].sum() / (DAYS_SHOWN / 7 - 1))
    surprising = poisson.sf(now - 1, max(before, 1)) < SURPRISE
    return {
        "thefts_per_day": per_day.tolist(),
        "last_week": now,
        "week_before": round(before, 1),
        "is_growing": bool(surprising and now >= 1.5 * before),
    }


def _count_closed(closed: pd.DataFrame, patterns: dict) -> None:
    """How many closed alerts each group has, and how many of them were fraud."""
    pattern, is_close = match(_columns(closed), patterns)
    for one in patterns["groups"]:
        alike = closed[is_close & (pattern == one["number"])]
        one["closed_alerts"] = len(alike)
        one["closed_fraud"] = int(alike.is_fraud.sum())


def _tell_apart(groups: list[dict]) -> None:
    """Groups with the same name also say how the thieves paid."""
    ways = {
        "online": "online",
        "swipe": "with the magnetic stripe",
        "contactless": "in shops",
        "chip": "in shops",
    }
    names = [one["name"] for one in groups]
    for one in groups:
        if names.count(one["name"]) > 1:
            one["name"] += f", {ways[max(one['channels'], key=one['channels'].get)]}"
    for name in {one["name"] for one in groups}:
        same = [one for one in groups if one["name"] == name]
        for letter, one in zip("ABCDEF", same, strict=False):
            one["name"] += f" ({letter})" if len(same) > 1 else ""


def _or_none(value: float) -> float | None:
    return None if pd.isna(value) else round(float(value), 4)


@test
def puts_every_fraud_in_a_group(found: dict, *args) -> None:
    patterns = found["patterns"]
    grouped = sum(one["payments"] for one in patterns["groups"])
    assert grouped == patterns["fraud"], f"{grouped} of {patterns['fraud']} frauds have a group"


@test
def gives_each_group_its_own_name(found: dict, *args) -> None:
    names = [one["name"] for one in found["patterns"]["groups"]]
    assert len(set(names)) == len(names), f"Some groups share a name: {sorted(names)}"


@test
def gives_each_group_its_own_number(found: dict, *args) -> None:
    given = sorted(one["number"] for one in found["patterns"]["groups"])
    assert given == list(range(1, len(given) + 1)), f"The groups have the numbers {given}"
