"""At the speed of the real world, 59 of 60 runs end here."""

import pandas as pd

if "condition" not in globals():
    from mage_ai.data_preparation.decorators import condition


@condition
def an_hour_is_over(hours: pd.DataFrame, *args, **kwargs) -> bool:
    return len(hours) > 0
