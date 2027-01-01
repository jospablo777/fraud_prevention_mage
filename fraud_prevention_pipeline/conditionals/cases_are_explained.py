"""Waits until `explain_cases` has asked the other models about each closed case."""

import pandas as pd

from fraud_prevention_pipeline.stores import database

if "condition" not in globals():
    from mage_ai.data_preparation.decorators import condition


@condition
def cases_are_explained(closed: pd.DataFrame, *args, **kwargs) -> bool:
    with database() as connection:
        [known] = connection.execute(
            "SELECT count(*) FROM analysis.cases WHERE payment_id = ANY(%s)",
            [closed.payment_id.tolist()],
        ).fetchone()
    return 0 < len(closed) == known
