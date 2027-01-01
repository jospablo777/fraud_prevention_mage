"""The days with which every later day is compared: those on which the scorecard was tested."""

import pandas as pd

from fraud_prevention_pipeline.monitoring import TABLES, known_until
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import database, lake, lake_is_ready

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

# With fewer test days in the table, its first week is the reference.
FEWEST_DAYS, FIRST_WEEK = 5, 7
LOCK = 7_001


@data_loader
def reference_days(*args, **kwargs) -> pd.DataFrame:
    """Empty once the reference of this scorecard is set, and while its days are not over."""
    nothing = pd.DataFrame({"day": pd.Series(dtype="datetime64[us]"), "payments": []})
    card = current()
    with database() as connection:
        connection.execute("SELECT pg_advisory_xact_lock(%s)", [LOCK])
        connection.execute(TABLES)
        known = connection.execute(
            "SELECT 1 FROM monitoring.reference WHERE model_version = %s", [card.version]
        ).fetchone()
        if known or not lake_is_ready():
            return nothing
        payments = lake()
        days = payments.sql("FROM full_days() ORDER BY day").df()
        if days.empty:
            return nothing
        over = known_until(payments, connection) - pd.Timedelta(hours=28)
    days = days[days.day <= over.tz_localize(None)]
    first, last = (pd.Timestamp(card.tested_on[side]) for side in ("first_day", "last_day"))
    tested = days[days.day.between(first, last)]
    if days.day.max() < last:
        return nothing
    if len(tested) >= FEWEST_DAYS:
        return tested.reset_index(drop=True)
    return days.head(FIRST_WEEK) if len(days) >= FIRST_WEEK else nothing


@test
def has_whole_days(days: pd.DataFrame, *args) -> None:
    gaps = days.day.diff().dropna()
    wrong = int((gaps != pd.Timedelta(days=1)).sum())
    assert wrong == 0, f"{wrong} gaps between the days of the reference"
