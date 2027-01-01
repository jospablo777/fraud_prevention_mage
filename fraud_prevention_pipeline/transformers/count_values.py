"""How often each value occurs, among all payments and among those reported as fraud."""

import numpy as np
import pandas as pd

from fraud_prevention_pipeline.features import CATEGORIES, CHANNELS, FEATURES
from fraud_prevention_pipeline.stores import BINS, MISSING, places

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

NAMES = {"channel": list(CHANNELS), "category": list(CATEGORIES)}


@transformer
def count_values(payments: pd.DataFrame, *args, **kwargs) -> dict:
    """Counts per bar of a chart. Both counts cover the same days, so a bar can also say how
    many of 1,000 payments with such a value were fraud.
    """
    weight, fraud = payments.weight.to_numpy(), payments.is_reported.to_numpy()
    details = {}
    for name in FEATURES:
        place, size = places(payments[name], name, NAMES.get(name))
        details[name] = {
            "payments": np.bincount(place, weight, minlength=size).round().astype(int).tolist(),
            "fraud": np.bincount(place[fraud], minlength=size).tolist(),
        }
    return {
        "usual": {
            "payments": round(float(weight.sum())),
            "fraud": int(fraud.sum()),
            "edges": {name: BINS[name] for name in FEATURES if name in BINS},
            "names": NAMES,
            "with_missing": MISSING,
            "details": details,
        }
    }


@test
def counts_every_payment(found: dict, *args) -> None:
    counts = found["usual"]
    for name, bars in counts["details"].items():
        missing = counts["payments"] - sum(bars["payments"])
        assert abs(missing) <= len(bars["payments"]), f"{name}: {missing} payments have no bar"


@test
def counts_every_fraud(found: dict, *args) -> None:
    counts = found["usual"]
    wrong = {
        name: sum(bars["fraud"])
        for name, bars in counts["details"].items()
        if sum(bars["fraud"]) != counts["fraud"]
    }
    assert not wrong, f"{counts['fraud']} payments were reported, but the bars have {wrong}"
