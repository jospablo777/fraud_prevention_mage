"""What each of the eight models behind the scorecard says about the alerts.

Source: Marx, Calmon and Ustun (2020), Predictive Multiplicity in Classification, on models of
equal quality that disagree about single cases, https://arxiv.org/abs/1909.06677
"""

import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.scorecard import Versions, current

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def ask_versions(alerts: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """The probability of each version, and that of the scorecard for comparison."""
    columns = {name: alerts[name].to_numpy() for name in FEATURES}
    card = current()
    return pd.DataFrame(
        {
            "payment_id": alerts.payment_id,
            "versions": Versions.load().probability(columns).round(5).tolist(),
            "probability": card.probability(card.points(columns)),
        }
    )


@test
def the_scorecard_lies_among_its_versions(answers: pd.DataFrame, *args) -> None:
    """It is their mean on the scale of log-odds, apart from rounding."""
    low = answers.versions.map(min) - 0.002
    high = answers.versions.map(max) + 0.002
    outside = answers[~answers.probability.between(low, high)]
    some = outside.payment_id.head(3).tolist()
    assert outside.empty, f"{len(outside)} scores are outside their versions, such as {some}"
