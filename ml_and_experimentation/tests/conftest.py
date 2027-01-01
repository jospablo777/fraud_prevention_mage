"""A small bank, whose history takes a second to compute."""

import polars as pl
import pytest

from fraud_ml.history import Days, table
from fraud_ml.recipes import scorecard, thin

BANK = {"cards": 400, "payments_per_day": 3.0, "fraud_share": 0.02}
DAYS = 12


@pytest.fixture(scope="session")
def rows() -> pl.DataFrame:
    return table(DAYS, **BANK)


@pytest.fixture(scope="session")
def model(rows):
    days = Days(rows)
    return scorecard(*thin(days, days.is_fraud), pairs=3)
