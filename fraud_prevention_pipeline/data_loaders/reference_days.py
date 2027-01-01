"""The days with which every later day is compared: those on which the scorecard was tested.

A stream that starts empty knows no card, so each day looks different from the one before. On
simulated days the features still move by up to 0.15 two weeks after the start, when most
profiles are full, and by less than 0.02 a week later. Such young days are no reference.
"""

import pandas as pd

from fraud_prevention_pipeline.features import MEMORY_DAYS
from fraud_prevention_pipeline.monitoring import TABLES, has_files, known_until
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import database, lake, lake_is_ready

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

WEEK = 7  # days. Without a weekend in the reference, every weekend would look strange.
LOCK = 7_001


@data_loader
def reference_days(*args, **kwargs) -> pd.DataFrame:
    """Empty once the reference of this scorecard is set, and while its days are not over.

    If the table has less than a week of the test days, its first week takes their place. A
    reference whose files are lost is set again.
    """
    nothing = pd.DataFrame({"day": pd.Series(dtype="datetime64[us]"), "payments": []})
    card = current()
    with database() as connection:
        connection.execute("SELECT pg_advisory_xact_lock(%s)", [LOCK])
        connection.execute(TABLES)
        known = connection.execute(
            "SELECT 1 FROM monitoring.reference WHERE model_version = %s", [card.version]
        ).fetchone()
        if (known and has_files(card.version)) or not lake_is_ready():
            return nothing
        payments = lake()
        days = payments.sql("FROM full_days() ORDER BY day").df()
        if days.empty:
            return nothing
        over = known_until(payments, connection) - pd.Timedelta(hours=28)
    days = days[days.day <= over.tz_localize(None)]
    first, last = (pd.Timestamp(card.tested_on[side]) for side in ("first_day", "last_day"))
    if days.day.max() < last:
        return nothing
    full = payments.execute(
        """
        SELECT day FROM payments($first, $last)
        GROUP BY day HAVING median(history_days) >= $memory
        """,
        {"first": days.day.min().date(), "last": days.day.max().date(), "memory": MEMORY_DAYS},
    ).df()
    days = days[(days.day - pd.Timedelta(days=WEEK)).isin(full.day)]
    tested = days[days.day.between(first, last)]
    found = tested if len(tested) >= WEEK else days.head(WEEK)
    return found.reset_index(drop=True) if len(found) >= WEEK else nothing


@test
def has_whole_days(days: pd.DataFrame, *args) -> None:
    gaps = days.day.diff().dropna()
    wrong = int((gaps != pd.Timedelta(days=1)).sum())
    assert wrong == 0, f"{wrong} gaps between the days of the reference"
