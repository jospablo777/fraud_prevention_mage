"""The payments of one day, for a report that a person asked for."""

import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.stores import SCORE, lake

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

SAMPLE = 20_000  # as many as in the sample of the reference


@data_loader
def payments_of_a_day(*args, day: str, **kwargs) -> pd.DataFrame:
    """`day` is a day of the bank, such as 2026-03-05. The sample is the same in each run."""
    return (
        lake()
        .execute(
            f"""
        SELECT {", ".join(FEATURES)}, {SCORE}, is_alert
        FROM scored($day, $day)
        ORDER BY hash(payment_id)
        LIMIT {SAMPLE}
        """,
            {"day": pd.Timestamp(day).date()},
        )
        .df()
    )


@test
def finds_payments(payments: pd.DataFrame, *args) -> None:
    assert len(payments), "The table has no payments of this day. It only keeps the last weeks."
