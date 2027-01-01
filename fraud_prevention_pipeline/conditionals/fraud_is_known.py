"""Waits for the first reports. Without them nobody can say what fraud looks like."""

import pandas as pd

from fraud_prevention_pipeline.stores import DAY_STARTS_AT, database

if "condition" not in globals():
    from mage_ai.data_preparation.decorators import condition

FEWEST = 50  # reported payments


@condition
def fraud_is_known(days: pd.DataFrame, *args, **kwargs) -> bool:
    """Asked before the payments are loaded, so a run that has to wait costs nothing."""
    if days.empty:
        return False
    with database() as connection:
        [reports] = connection.execute(
            "SELECT count(*) FROM fraud_reports WHERE reported_at >= %s",
            [days.day.min() + pd.Timedelta(hours=DAY_STARTS_AT)],
        ).fetchone()
    return reports >= FEWEST
