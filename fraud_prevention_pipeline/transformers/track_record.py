"""How the alerts of each kind ended.

"High" says little to an analyst who does not know how often it was right. Counts of closed
cases do, and people read "84 of 140" more safely than a percentage: Hoffrage et al. (2000),
Communicating Statistical Information, https://doi.org/10.1126/science.290.5500.2261
"""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.explanations import THEME
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.risk import LEVELS, level_numbers
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import database, query

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

NAMES = [one.name for one in LEVELS]
AGREE = ((8, "8"), (6, "6 or 7"), (0, "5 or fewer"))  # of the eight versions
PARTS = 10  # of the alerts, ordered by their probability


@transformer
def track_record(closed: pd.DataFrame, *args, **kwargs) -> dict:
    """Alerts, frauds and the mean probability for each level and each answer of a check."""
    with database() as connection:
        answers = query(
            connection,
            """
            SELECT payment_id, (unusual ->> 'label')::boolean AS unusual, pattern, versions,
                (second_opinion ->> 'probability')::float8 AS second
            FROM analysis.cases
            WHERE payment_id = ANY(%(ids)s)
            """,
            {"ids": closed.payment_id.tolist()},
        )
    cases = closed.merge(answers, on="payment_id", validate="one_to_one")
    given = level_numbers(cases.probability.to_numpy())
    cases["level"] = [NAMES[one] for one in given]
    cases["second"] = [NAMES[one] for one in level_numbers(cases.second.to_numpy())]
    same = (level_numbers(np.array(cases.versions.tolist())) == given[:, None]).sum(axis=1)
    cases["agree"] = [next(name for least, name in AGREE if one >= least) for one in same]
    cases["unusual"] = cases.unusual.map({True: "unusual", False: "not unusual"})
    cases["theme"] = _strongest_theme(cases)
    cases["part"] = pd.qcut(cases.probability, PARTS, labels=False, duplicates="drop")
    return {
        "track_record": {
            "first_day": f"{cases.event_time.min().date()}",
            "last_day": f"{cases.event_time.max().date()}",
            "alerts": len(cases),
            "fraud": int(cases.is_fraud.sum()),
            "told_by": cases.told_by.value_counts().to_dict(),
            "level": _counts(cases, ["level"]),
            "second_opinion": _counts(cases, ["level", "second"]),
            "versions": _counts(cases, ["level", "agree"]),
            "unusual": _counts(cases, ["level", "unusual"]),
            "theme": _counts(cases, ["theme"]),
            "pattern": _counts(cases, ["pattern"]),
            "reliability": _counts(cases, ["part"]),
        }
    }


def _strongest_theme(cases: pd.DataFrame) -> pd.Series:
    """The theme whose details raise the score the most."""
    card = current()
    points = card.by_feature(card.points({name: cases[name].to_numpy() for name in FEATURES}))
    themes = pd.DataFrame(points, columns=list(FEATURES), index=cases.index).T.groupby(THEME).sum()
    return themes.T.idxmax(axis=1)


def _counts(cases: pd.DataFrame, names: list[str]) -> list[dict]:
    """A row per group. Cases without an answer, such as a pattern, are in none of them."""
    groups = cases.dropna(subset=names).groupby(names, sort=True)
    table = groups.agg(
        alerts=("is_fraud", "size"), fraud=("is_fraud", "sum"), probability=("probability", "mean")
    )
    return table.round(4).reset_index().to_dict("records")


@test
def counts_each_case_once_per_question(found: dict, *args) -> None:
    record = found["track_record"]
    for question in ("level", "second_opinion", "versions", "theme", "reliability"):
        counted = sum(row["alerts"] for row in record[question])
        assert counted == record["alerts"], f"{question}: {counted} of {record['alerts']} cases"
