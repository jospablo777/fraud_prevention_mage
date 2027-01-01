"""Fits the monitors of NannyML on the reference and keeps them for the days to come.

Sources:
  NannyML, Univariate Drift Detection,
      https://nannyml.readthedocs.io/en/stable/how_it_works/univariate_drift_detection.html
  Białek et al. (2024), Estimating Model Performance Under Covariate Shift Without Labels,
      https://arxiv.org/abs/2401.08348
docs/decisions.md says why these distances were chosen.
"""

import nannyml as nml
import numpy as np
import pandas as pd
from nannyml.io.store import FilesystemStore

from fraud_prevention_pipeline.monitoring import folder
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import NUMBERS, SCORE, TEXTS

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

# NannyML counts a feature in 10,000 bins of equal width (its manual says quantiles, its code is at
# https://github.com/NannyML/nannyml/blob/v0.13.1/nannyml/drift/univariate/methods.py).
# The logarithm spreads features with a few very large values over the bins. It changes no rank,
# so the statistic stays the same.
SKEWED = ("amount", "times_usual_amount", "spent_24h", "minutes_since_last", "travel_kmh")


@transformer
def fit_monitors(payments: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """Returns how far the days of the reference are from the whole of it.

    The univariate monitor compares the distribution of each feature with the reference. The
    estimator (CBPE) turns the scores of a day into the recall and the precision that they
    promise. NannyML copies what it gets several times, so each one gets only its columns.
    """
    compared = [*NUMBERS, *TEXTS, SCORE]
    spread = {name: np.log1p(payments[name]) for name in SKEWED}
    inputs = nml.UnivariateDriftCalculator(
        column_names=compared,
        timestamp_column_name="bank_time",
        continuous_methods=["kolmogorov_smirnov"],
        categorical_methods=["l_infinity"],
        chunk_period="D",
    ).fit(payments[["bank_time", *compared]].assign(**spread))
    inputs.result.reference_data = None  # 73 MB that only its own plots of distributions use
    performance = nml.CBPE(
        problem_type="classification_binary",
        y_pred_proba=SCORE,
        y_pred="is_alert",
        y_true="is_reported",
        timestamp_column_name="bank_time",
        metrics=["recall", "precision"],
        chunk_period="D",
    ).fit(
        payments[["bank_time", SCORE, "is_alert", "is_reported"]].astype(
            {"is_alert": int, "is_reported": int}
        )
    )
    store = FilesystemStore(root_path=str(folder() / current().version))
    store.store(inputs, filename="inputs.pkl")
    store.store(performance, filename="performance.pkl")

    drift = inputs.result.filter(period="reference").to_df()
    rows = [
        {
            "subject": name,
            "usual": values["value"].mean(),
            "limit": values["upper_threshold"].iloc[0],
            "largest": values["value"].max(),
        }
        for name in inputs.column_names
        for values in [drift[name].droplevel(0, axis=1)]  # one method per feature
    ]
    return pd.DataFrame(rows)


@test
def knows_every_feature(limits: pd.DataFrame, *args) -> None:
    lacking = {*NUMBERS, *TEXTS, SCORE} - set(limits.subject)
    assert not lacking, f"No limit for {lacking}"


@test
def finds_the_reference_close_to_itself(limits: pd.DataFrame, *args) -> None:
    worst = limits.loc[limits.usual.idxmax()]
    assert worst.usual < 0.05, f"{worst.subject} moves by {worst.usual:.3f} from day to day"
