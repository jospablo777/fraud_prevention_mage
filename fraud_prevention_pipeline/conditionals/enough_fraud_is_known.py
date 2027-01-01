"""Waits for enough reported fraud. Without it nobody can say what is usual.

A bank of 5,000 cards has enough after the two weeks of the reference, as a rule.
"""

import pandas as pd

if "condition" not in globals():
    from mage_ai.data_preparation.decorators import condition

FEWEST = 50  # reported payments


@condition
def enough_fraud_is_known(payments: pd.DataFrame, usual: pd.DataFrame, *args, **kwargs) -> bool:
    """`count_reports` also divides by the cards that are usually reported on the same day, with
    an alert and without one.
    """
    if payments.is_reported.sum() < FEWEST or usual.empty:
        return False
    return bool((usual.iloc[0][["alerted", "missed"]] > 0).all())
