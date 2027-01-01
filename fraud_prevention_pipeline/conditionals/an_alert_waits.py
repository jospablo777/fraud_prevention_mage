"""Most runs find no new alert and end here."""

import pandas as pd

if "condition" not in globals():
    from mage_ai.data_preparation.decorators import condition


@condition
def an_alert_waits(alerts: pd.DataFrame, *args, **kwargs) -> bool:
    return len(alerts) > 0
