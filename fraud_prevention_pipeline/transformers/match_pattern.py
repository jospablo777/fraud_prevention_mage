"""Finds the group of reported fraud that each alert resembles."""

import pandas as pd

from fraud_prevention_pipeline.analysis import fact
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.patterns import match
from fraud_prevention_pipeline.stores import database

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def match_pattern(alerts: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """The number of the pattern, or nothing for an alert beyond the reach of all of them.

    `compared_until` is the last day that the patterns know. With it, `alerts_to_explain` sees
    which cases to compare again.
    """
    with database() as connection:
        patterns = fact(connection, "patterns")
        [until] = connection.execute(
            "SELECT max(last_day) FROM analysis.facts WHERE name = 'patterns'"
        ).fetchone()
    found = pd.DataFrame({"payment_id": alerts.payment_id, "pattern": None})
    if patterns:
        numbers, is_close = match({name: alerts[name] for name in FEATURES}, patterns)
        found["pattern"] = pd.array(numbers, dtype="Int64")
        found.loc[~is_close, "pattern"] = None
    return found.assign(compared_until=until)


@test
def has_a_row_per_alert(matches: pd.DataFrame, *args) -> None:
    repeated = int(matches.payment_id.duplicated().sum())
    assert repeated == 0, f"{repeated} alerts come twice"
