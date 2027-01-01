"""The newest days of the bank, as long as no run has learned from them yet."""

import pandas as pd

from fraud_prevention_pipeline.analysis import TABLES
from fraud_prevention_pipeline.stores import database, lake, lake_is_ready

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

FEWEST_DAYS = 7  # A week has all its days in it: people pay differently at the weekend.
LOCK = 7_002


@data_loader
def days_to_learn(*args, **kwargs) -> pd.DataFrame:
    """Up to `most_days` full days. Empty if the facts called `subject` are from the newest one."""
    nothing = pd.DataFrame({"day": pd.Series(dtype="datetime64[us]"), "payments": []})
    with database() as connection:
        connection.execute("SELECT pg_advisory_xact_lock(%s)", [LOCK])
        connection.execute(TABLES)
        known = connection.execute(
            "SELECT last_day FROM analysis.facts WHERE name = %s", [kwargs["subject"]]
        ).fetchone()
    if not lake_is_ready():
        return nothing
    days = lake().sql("FROM full_days() ORDER BY day").df()
    if len(days) < FEWEST_DAYS or (known and days.day.max() <= pd.Timestamp(known[0])):
        return nothing
    return days.tail(int(kwargs["most_days"])).reset_index(drop=True)


@test
def has_whole_days(days: pd.DataFrame, *args) -> None:
    gaps = days.day.diff().dropna()
    wrong = int((gaps != pd.Timedelta(days=1)).sum())
    assert wrong == 0, f"{wrong} gaps between the days"
