"""Runs the housekeeping of the scored payments table. Scheduled in triggers.yaml."""

import os

from fraud_prevention_pipeline.lake import maintain

if "custom" not in globals():
    from mage_ai.data_preparation.decorators import custom
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@custom
def maintain_lake(*args, **kwargs) -> dict[str, int]:
    result = maintain(
        table_path=f"{os.environ['LAKE_ROOT']}/scored_payments",
        keep_days=int(os.environ["LAKE_RETENTION_DAYS"]),
    )
    print(result)
    return result


@test
def keeps_no_more_days_than_asked(result: dict[str, int], *args) -> None:
    limit = int(os.environ["LAKE_RETENTION_DAYS"])
    assert result["days"] <= limit, f"The table holds {result['days']} days of {limit} allowed"


@test
def ends_with_few_files(result: dict[str, int], *args) -> None:
    """A day is one file after the merge, or a few if it is larger than 100 MB."""
    limit = 4 * max(result["days"], 1)
    assert result["files"] <= limit, f"{result['files']} files for {result['days']} days"
