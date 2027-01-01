"""The usual values, as the pipeline `set_reference` left them."""

import pandas as pd

from fraud_prevention_pipeline.monitoring import folder
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import database

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def reference_facts(days: pd.DataFrame, *args, **kwargs) -> dict:
    """Adds where the tables of the reference are."""
    version = current().version
    with database() as connection:
        [facts, last_day] = connection.execute(
            "SELECT facts, last_day FROM monitoring.reference WHERE model_version = %s", [version]
        ).fetchone()
    return facts | {"folder": str(folder() / version), "last_day": str(last_day)}


@test
def has_the_fitted_monitors(facts: dict, *args) -> None:
    from pathlib import Path

    for name in ("inputs.pkl", "performance.pkl", "shops.parquet", "usual_reports.parquet"):
        assert Path(facts["folder"], name).exists(), f"{name} is missing on the volume"
