"""Two days of real card payments, September 2013, split by time.

The data set is the credit card fraud collection of the ULB Machine Learning Group:
284,807 payments, 492 of them fraud. `V1` to `V28` are principal components, so the
original meaning of each column is not public. The time, the amount and the label are, and
the simulator is calibrated on them.

Dal Pozzolo et al. (2015), Calibrating Probability with Undersampling for Unbalanced
Classification, https://doi.org/10.1109/SSCI.2015.33. The data set has a page at
https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud
"""

from __future__ import annotations

import hashlib
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Self

import numpy as np
import polars as pl

FEATURES = (*(f"v{number}" for number in range(1, 29)), "amount")
URL = "https://storage.googleapis.com/download.tensorflow.org/data/creditcard.csv"
SHA256 = "76274b691b16a6c49d3f159c883398e03ccd6d1ee12d9d8ee38f4b4b98551a89"


@dataclass(frozen=True, slots=True)
class RealPayments:
    """Payments in time order. `features` has one column per name in `FEATURES`."""

    seconds: np.ndarray
    features: np.ndarray
    is_fraud: np.ndarray

    def __len__(self) -> int:
        return len(self.is_fraud)

    def __getitem__(self, rows: slice | np.ndarray) -> Self:
        return type(self)(self.seconds[rows], self.features[rows], self.is_fraud[rows])

    @property
    def amount(self) -> np.ndarray:
        return self.features[:, FEATURES.index("amount")]

    def summary(self) -> dict[str, float | int]:
        return {
            "payments": len(self),
            "fraud": int(self.is_fraud.sum()),
            "from_hour": round(float(self.seconds[0]) / 3600, 1),
            "to_hour": round(float(self.seconds[-1]) / 3600, 1),
        }


@dataclass(frozen=True, slots=True)
class Split:
    """Consecutive periods. The model never sees a payment made after its training hours."""

    train: RealPayments
    validation: RealPayments
    test: RealPayments


def digest(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def download(path: Path) -> None:
    """Fetch the data set (151 MB) from TensorFlow's public copy and check its hash."""
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_suffix(".partial")
    urllib.request.urlretrieve(URL, partial)
    if (found := digest(partial)) != SHA256:
        partial.unlink()
        raise ValueError(f"{URL} has SHA-256 {found}, expected {SHA256}")
    partial.rename(path)


def load(path: Path) -> RealPayments:
    """Read the CSV, drop repeated rows and sort by time.

    1,081 rows repeat another one in every column. A copy on each side of a split would
    let the model see part of its own test.
    """
    if not path.exists():
        raise FileNotFoundError(f"{path} is missing. Run `make data` to download it.")
    frame = (
        pl.read_csv(path, schema_overrides={"Time": pl.Float64})
        .unique(keep="first", maintain_order=True)
        .sort("Time", maintain_order=True)
        .rename(str.lower)
    )
    return RealPayments(
        seconds=frame["time"].to_numpy(),
        features=frame.select(pl.col(FEATURES).cast(pl.Float64)).to_numpy(),
        is_fraud=frame["class"].to_numpy() == 1,
    )


def split_by_time(payments: RealPayments, train: float = 0.6, validation: float = 0.2) -> Split:
    """Cut at two moments, so payments of one second stay in one part."""
    rows = len(payments)
    first = payments.seconds[int(rows * train)]
    second = payments.seconds[int(rows * (train + validation))]
    before, after = np.searchsorted(payments.seconds, [first, second])
    return Split(payments[:before], payments[before:after], payments[after:])
