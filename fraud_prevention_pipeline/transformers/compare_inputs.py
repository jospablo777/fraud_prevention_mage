"""Compares each feature of a day with the reference, by the distances of NannyML."""

import numpy as np
import pandas as pd
from nannyml import UnivariateDriftCalculator
from nannyml.io.store import FilesystemStore

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.monitoring import measured
from fraud_prevention_pipeline.stores import MISSING, SCORE

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

# As in `fit_monitors`
SKEWED = ("amount", "times_usual_amount", "spent_24h", "minutes_since_last", "travel_kmh")

# NannyML's limit is three standard deviations above the mean of the reference days. A
# feature that hardly moves gets a limit that calm days pass. On 84 calm days of four banks
# no feature moved by more than 0.03.
SMALLEST_SHIFT = 0.04

# Chance alone moves a feature by more than 2 / sqrt(number of values) on one day in 1,500 or
# fewer: Massart (1990), The Tight Constant in the Dvoretzky-Kiefer-Wolfowitz Inequality,
# https://doi.org/10.1214/aop/1176990746
# With 47,000 payments a day that is 0.01. It matters for a small bank.
CHANCE = 2.0


@transformer
def compare_inputs(payments: pd.DataFrame, facts: dict, *args, **kwargs) -> pd.DataFrame:
    """The shift of each feature and of the score, from 0 to 1.

    For a number it is the Kolmogorov-Smirnov statistic, for a name the L-infinity distance.
    Both say the same: at least this share of the payments moved to other values. NannyML
    leaves missing values out, so a change of their share counts here as well. On a day without
    any value, this change is all there is.

    https://nannyml.readthedocs.io/en/stable/how_it_works/univariate_drift_detection.html
    defines both.
    """
    calculator = FilesystemStore(root_path=facts["folder"]).load(
        filename="inputs.pkl", as_type=UnivariateDriftCalculator
    )
    spread = {name: np.log1p(payments[name].clip(lower=0)) for name in SKEWED}
    shifts = calculator.calculate(payments.assign(**spread)).filter(period="analysis").to_df()
    days = pd.to_datetime(shifts["chunk", "chunk", "start_date"]).dt.normalize()
    missing = payments[list(MISSING)].isna().groupby(payments.day).mean()
    known = payments[calculator.column_names].notna().groupby(payments.day).sum()
    rows = []
    for name in calculator.column_names:
        smallest = max(facts["limits"][name]["limit"], SMALLEST_SHIFT)
        limits = np.maximum(smallest, CHANCE / np.sqrt(known[name].loc[days].clip(lower=1)))
        values = shifts[name].droplevel(0, axis=1)["value"].to_numpy()
        if name in MISSING:
            usual = facts["shares"][name]["usual"][0]  # the first bar has the missing values
            values = np.fmax(values, (missing[name].loc[days] - usual).abs())
        rows += [
            {
                "day": day,
                "monitor": "score" if name == SCORE else "inputs",
                "subject": "distribution" if name == SCORE else name,
                "value": value,
                "usual": facts["limits"][name]["usual"],
                "high": limit,
            }
            for day, value, limit in zip(days, values, limits, strict=True)
        ]
    return measured(rows)


@test
def compares_every_feature(measures: pd.DataFrame, *args) -> None:
    compared = measures.groupby("day").subject.nunique()
    assert (compared == len(FEATURES) + 1).all(), f"Comparisons per day: {compared.to_dict()}"


@test
def stays_between_nothing_and_everything(measures: pd.DataFrame, *args) -> None:
    wrong = measures[~measures.value.between(0, 1)]
    assert wrong.empty, f"Shifts outside 0 to 1: {wrong.subject.tolist()}"
