"""Most runs find no new day and end here."""

import pandas as pd

if "condition" not in globals():
    from mage_ai.data_preparation.decorators import condition


@condition
def a_day_is_over(days: pd.DataFrame, *args, **kwargs) -> bool:
    return len(days) > 0
