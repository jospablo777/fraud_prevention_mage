"""The scored payments of the days that wait for a verdict."""

import pandas as pd

from fraud_prevention_pipeline.monitoring import DAY_STARTS_AT, NUMBERS, SCORE, TEXTS, lake

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def payments_to_judge(days: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    payments = lake()
    payments.register("wanted", days)
    numbers = ", ".join(f"{name}::FLOAT AS {name}" for name in NUMBERS)
    table = payments.execute(
        f"""
        SELECT day, event_time::TIMESTAMP - INTERVAL {DAY_STARTS_AT} HOUR AS bank_time,
            payment_id, card_id, merchant_id, {", ".join(TEXTS)}, {numbers},
            {SCORE}::FLOAT AS {SCORE}, is_alert, review_cost
        FROM payments($first, $last)
        WHERE day IN (SELECT day::DATE FROM wanted)
        ORDER BY event_time
        """,
        {"first": days.day.min().date(), "last": days.day.max().date()},
    ).df()
    return table.astype(dict.fromkeys(("card_id", "merchant_id"), "category"))


@test
def has_a_score_for_every_payment(payments: pd.DataFrame, *args) -> None:
    lacking = int(payments[SCORE].isna().sum())
    assert lacking == 0, f"{lacking} payments have no score"


@test
def comes_in_order(payments: pd.DataFrame, *args) -> None:
    """NannyML puts together what follows each other."""
    assert payments.bank_time.is_monotonic_increasing, "An earlier payment comes after a later one"
