"""Tests whether the data is whole: all payments of a day with Evidently, each shop with SQL.

Sources:
  Breck et al. (2019), Data Validation for Machine Learning,
      https://mlsys.org/Conferences/2019/doc/2019/167.pdf
  Schelter et al. (2018), Automating Large-Scale Data Quality Verification,
      https://www.vldb.org/pvldb/vol11/p1781-schelter.pdf
  Evidently, documentation, https://docs.evidentlyai.com
"""

import json

import duckdb
import pandas as pd
from evidently import DataDefinition, Dataset, Report
from evidently.core.metric_types import Metric
from evidently.metrics import MissingValueCount, OutListValueCount, OutRangeValueCount, RowCount
from evidently.tests import gte, lte

from fraud_prevention_pipeline.monitoring import EXTREME, measured

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

FEWEST_PAYMENTS = 0.7  # of the usual number
MOST_UNUSUAL_AMOUNTS = 10 * (1 - EXTREME)
MOST_WITHOUT_DEVICE = 1.5  # times the usual share

# A shop is silent if it sent the device before and leaves it out now. It uses another unit if
# half of its amounts are far above its usual ones.
SILENT, SILENT_BEFORE, FEWEST_ONLINE = 0.8, 0.5, 8
FACTOR, FEWEST_IN_SHOP, FEWEST_BEFORE = 30, 5, 20
MOST_BROKEN_SHOPS = 2


@transformer
def check_data(payments: pd.DataFrame, facts: dict, *args, **kwargs) -> pd.DataFrame:
    """One row per check and day, with the limits that Evidently tested."""
    usual, names = facts["without_device"], facts["names"]
    fewest = FEWEST_PAYMENTS * facts["payments_per_day"]
    largest, most = facts["largest_amount"], MOST_WITHOUT_DEVICE * usual
    of_all = {
        "payments": RowCount(tests=[gte(fewest)]),
        "unusual_amounts": OutRangeValueCount(
            column="amount", left=0, right=largest, share_tests=[lte(MOST_UNUSUAL_AMOUNTS)]
        ),
        "unknown_channels": OutListValueCount(
            column="channel", values=names["channel"], share_tests=[lte(0)]
        ),
        "unknown_categories": OutListValueCount(
            column="category", values=names["category"], share_tests=[lte(0)]
        ),
    }
    of_online = {"without_device": MissingValueCount(column="device_days", share_tests=[lte(most)])}
    limits = {
        "payments": {"usual": facts["payments_per_day"], "low": fewest},
        "unusual_amounts": {"usual": 1 - EXTREME, "high": MOST_UNUSUAL_AMOUNTS},
        "without_device": {"usual": usual, "high": most},
        "silent_shops": {"usual": 0, "high": MOST_BROKEN_SHOPS},
        "shops_in_cents": {"usual": 0, "high": MOST_BROKEN_SHOPS},
    }
    nothing = {"usual": 0, "high": 0}
    rows = []
    for day, paid in payments.groupby("day"):
        shops = _broken_shops(paid, facts["folder"])
        found = {
            **_run(of_all, paid),
            **_run(of_online, paid[paid.channel == "online"]),
            "repeated_payments": (int(paid.payment_id.duplicated().sum()), {}),
            **{subject: (len(those), {"shops": those[:20]}) for subject, those in shops.items()},
        }
        rows += [
            {"day": day, "monitor": "data", "subject": subject, "value": value, "detail": detail}
            | limits.get(subject, nothing)
            for subject, (value, detail) in found.items()
        ]
    return measured(rows)


def _run(checks: dict[str, Metric], table: pd.DataFrame) -> dict[str, tuple[float, dict]]:
    """What each metric of Evidently measured, and whether its test passed."""
    numbers, texts = ["amount", "device_days"], ["channel", "category"]
    data = Dataset.from_pandas(
        table[[*numbers, *texts]],
        data_definition=DataDefinition(numerical_columns=numbers, categorical_columns=texts),
    )
    result = json.loads(Report(list(checks.values())).run(data, None).json())
    values = [one["value"] for one in result["metrics"]]
    return {
        subject: (
            value["share"] if isinstance(value, dict) else value,
            {"passed": test["status"] == "SUCCESS"},
        )
        for subject, value, test in zip(checks, values, result["tests"], strict=True)
    }


def _broken_shops(paid: pd.DataFrame, folder: str) -> dict[str, list[str]]:
    shops = duckdb.execute(
        f"""
        WITH today AS (
            SELECT merchant_id::VARCHAR AS merchant_id, count(*) AS payments,
                median(amount) AS amount, count(*) FILTER (channel = 'online') AS online,
                count(*) FILTER (channel = 'online' AND device_days IS NULL) AS without_device
            FROM paid GROUP BY ALL
        )
        SELECT merchant_id,
            today.online >= $online AND today.without_device >= $silent * today.online
                AND usual.without_device < $before * usual.online AS silent,
            today.payments >= $few AND usual.payments >= $few_before
                AND today.amount > $factor * usual.amount AS in_cents
        FROM today JOIN read_parquet('{folder}/shops.parquet') AS usual USING (merchant_id)
        ORDER BY today.payments DESC
        """,
        {
            "online": FEWEST_ONLINE,
            "silent": SILENT,
            "before": SILENT_BEFORE,
            "few": FEWEST_IN_SHOP,
            "few_before": FEWEST_BEFORE,
            "factor": FACTOR,
        },
    ).df()
    return {
        "silent_shops": shops.merchant_id[shops.silent].tolist(),
        "shops_in_cents": shops.merchant_id[shops.in_cents].tolist(),
    }


@test
def runs_every_check_on_every_day(measures: pd.DataFrame, *args) -> None:
    checks = measures.groupby("day").subject.nunique()
    assert (checks == 8).all(), f"Checks per day: {checks.to_dict()}"
