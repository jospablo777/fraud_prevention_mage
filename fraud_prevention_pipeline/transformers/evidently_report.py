"""A full report of Evidently on one day against the reference, for whoever wants every detail."""

import pandas as pd
from evidently import DataDefinition, Dataset, Report
from evidently.presets import DataDriftPreset, DataSummaryPreset

from fraud_prevention_pipeline.monitoring import folder
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import NUMBERS, SCORE, TEXTS

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def evidently_report(payments: pd.DataFrame, *args, day: str, **kwargs) -> dict:
    """Evidently compares each feature with a distance of its own choice, here Jensen-Shannon
    for all of them, so that one threshold fits numbers and names.

    0.1 is Evidently's default for it, https://docs.evidentlyai.com/metrics/customize_data_drift
    """
    then = pd.read_parquet(folder() / current().version / "sample.parquet")
    columns = [*NUMBERS, SCORE, *TEXTS]
    definition = DataDefinition(
        numerical_columns=[*NUMBERS, SCORE], categorical_columns=list(TEXTS)
    )
    now, reference = (
        Dataset.from_pandas(
            table[columns].astype(dict.fromkeys(TEXTS, "str")), data_definition=definition
        )
        for table in (payments, then)
    )
    report = Report(
        [DataDriftPreset(method="jensenshannon", threshold=0.1), DataSummaryPreset()],
        metadata={"day": day},
    )
    return {"day": day, "html": report.run(now, reference).get_html_str(as_iframe=False)}


@test
def is_a_page(report: dict, *args) -> None:
    assert "</html>" in report["html"], "Evidently returned no complete page"
