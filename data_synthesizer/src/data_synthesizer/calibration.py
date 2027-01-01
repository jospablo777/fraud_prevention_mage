"""Parameters measured on real payments, written by `fraud_ml.calibration`.

The payments are those of Dal Pozzolo et al. (2015), Calibrating Probability with Undersampling
for Unbalanced Classification, https://doi.org/10.1109/SSCI.2015.33
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import cache
from pathlib import Path

import numpy as np

PATH = Path(__file__).with_name("calibration.json")


@dataclass(frozen=True, slots=True)
class Calibration:
    fraud_share: float
    rhythm: np.ndarray  # payments per quarter hour from midnight, over their mean
    fraud_rhythm: np.ndarray  # the same for fraud
    burst_deviation: float  # of the payment rate from its trend, relative
    burst_memory_seconds: float
    amounts_cents: np.ndarray  # quantiles on an even grid of ranks
    attacks: tuple[np.ndarray, ...]  # per attack, seconds since the step before and cents


@cache
def load(path: Path = PATH) -> Calibration:
    values = json.loads(path.read_text())
    return Calibration(
        fraud_share=values["fraud_share"],
        rhythm=np.array(values["rhythm"]),
        fraud_rhythm=np.array(values["fraud_rhythm"]),
        burst_deviation=values["burst_deviation"],
        burst_memory_seconds=values["burst_memory_seconds"],
        amounts_cents=np.array(values["amounts_cents"], dtype=np.int64),
        attacks=tuple(np.array(steps, dtype=float) for steps in values["attacks"]),
    )
