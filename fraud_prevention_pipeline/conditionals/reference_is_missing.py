"""The reference is set once per scorecard. All later runs of the pipeline end here."""

import pandas as pd

if "condition" not in globals():
    from mage_ai.data_preparation.decorators import condition


@condition
def reference_is_missing(days: pd.DataFrame, *args, **kwargs) -> bool:
    return len(days) > 0
