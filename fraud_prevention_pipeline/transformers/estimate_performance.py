"""Estimates from the scores alone how much fraud the scorecard finds, before any report.

Sources:
  Białek et al. (2024), Estimating Model Performance Under Covariate Shift Without Labels,
      https://arxiv.org/abs/2401.08348
  NannyML, Estimation of Performance of the Monitored Model,
      https://nannyml.readthedocs.io/en/stable/how_it_works/performance_estimation.html
"""

import pandas as pd
from nannyml import CBPE
from nannyml.io.store import FilesystemStore

from fraud_prevention_pipeline.monitoring import measured

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def estimate_performance(payments: pd.DataFrame, facts: dict, *args, **kwargs) -> pd.DataFrame:
    """Recall and precision by NannyML's confidence-based estimate (CBPE).

    A score of 0.3 promises three frauds in ten such payments. The estimate adds up these
    promises, so it follows a change of the inputs. After a concept drift the promises are
    wrong and the estimate with them. The gap to the reports then shows the drift.
    """
    estimator = FilesystemStore(root_path=facts["folder"]).load(
        filename="performance.pkl", as_type=CBPE
    )
    result = estimator.estimate(payments.astype({"is_alert": int}))
    before = result.filter(period="reference").to_df()
    now = result.filter(period="analysis").to_df()
    days = pd.to_datetime(now["chunk", "start_date"]).dt.normalize()
    rows = [
        {
            "day": day,
            "monitor": "estimate",
            "subject": metric,
            "value": value,
            "usual": before[metric, "value"].mean(),
            "low": now[metric, "lower_threshold"].iloc[0],
            "high": now[metric, "upper_threshold"].iloc[0],
        }
        for metric in ("recall", "precision")
        for day, value in zip(days, now[metric, "value"], strict=True)
    ]
    return measured(rows)


@test
def estimates_every_day(measures: pd.DataFrame, *args) -> None:
    estimated = measures.groupby("day").subject.nunique()
    assert (estimated == 2).all(), f"Estimates per day: {estimated.to_dict()}"


@test
def is_a_share(measures: pd.DataFrame, *args) -> None:
    assert measures.value.between(0, 1).all(), f"Estimates {measures.value.tolist()}"
