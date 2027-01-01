"""The forest as arrays must say what scikit-learn says, and its reasons must be rare."""

from datetime import date, datetime

import numpy as np
import pytest

from fraud_prevention_pipeline.features import CATEGORIES, CHANNELS, FEATURES
from fraud_prevention_pipeline.usual import (
    NAMES,
    NUMBERS,
    RANKS,
    RARE,
    Usual,
    forest_arrays,
    inputs,
    knows,
    steps_of,
    three_digits,
)

PAYMENTS = 4000


@pytest.fixture(scope="module")
def columns() -> dict:
    """Payments of a made-up bank: mostly small, near home, in known shops."""
    rng = np.random.default_rng(7)
    numbers = {name: rng.gamma(2.0, 1.0, PAYMENTS) for name in NUMBERS}
    numbers["amount"] = np.exp(rng.normal(3, 1, PAYMENTS))
    numbers["country_days"] = np.where(rng.random(PAYMENTS) < 0.01, 0.0, 14.0)
    numbers["minutes_since_last"][::50] = np.nan
    names = {
        "channel": rng.choice(CHANNELS, PAYMENTS, p=(0.3, 0.38, 0.31, 0.01)).tolist(),
        "category": rng.choice(CATEGORIES, PAYMENTS).tolist(),
    }
    numbers["device_days"][np.array(names["channel"]) != "online"] = np.nan
    return numbers | names


@pytest.fixture(scope="module")
def fitted(columns):
    ensemble = pytest.importorskip("sklearn.ensemble")
    shares = {
        name: {one: columns[name].count(one) / PAYMENTS for one in sorted(set(columns[name]))}
        for name in NAMES
    }
    rows = inputs(columns, shares)
    forest = ensemble.IsolationForest(n_estimators=150, max_samples=256, random_state=0).fit(rows)
    scores = -forest.score_samples(rows)
    arrays = forest_arrays(forest) | {
        "limit": np.quantile(scores, 0.99),
        "scores": np.quantile(scores, RANKS),
        "usual": np.array([np.nanmedian(columns[name]) for name in NUMBERS]),
    }
    for name in NUMBERS:
        arrays[f"{name}_values"], arrays[f"{name}_up_to"] = steps_of(columns[name])
    for name in NAMES:
        arrays[f"{name}_names"] = np.array(list(shares[name]))
        arrays[f"{name}_shares"] = np.array(list(shares[name].values()))
    return Usual.read(Usual(arrays).file()), scores


def row(columns: dict, place: int) -> dict:
    values = {name: columns[name][place] for name in FEATURES}
    return {
        name: None if isinstance(value, float) and np.isnan(value) else value
        for name, value in values.items()
    }


def test_the_arrays_score_as_the_library_does(fitted, columns) -> None:
    usual, expected = fitted
    np.testing.assert_allclose(usual.score(columns), expected, atol=1e-7)
    some = [row(columns, place) for place in range(20)]
    np.testing.assert_allclose(usual.score(some), expected[:20], atol=1e-7)


def test_one_payment_in_a_hundred_gets_the_label(fitted, columns) -> None:
    usual, _ = fitted
    assert (usual.score(columns) > usual.limit).mean() == pytest.approx(0.01, abs=0.001)


def test_a_rank_is_the_part_of_less_unusual_payments(fitted) -> None:
    usual, scores = fitted
    assert usual.rank(usual.limit) == pytest.approx(0.99, abs=1e-3)
    assert usual.rank(float(np.median(scores))) == pytest.approx(0.5, abs=0.01)
    assert usual.rank(0.0) == 0
    assert usual.rank(1.0) == pytest.approx(0.9999), "Nobody can say more with so few payments"


def test_reasons_name_what_is_rare(fitted, columns) -> None:
    usual, scores = fitted
    strange = row(columns, int(np.argmin(scores))) | {"country_days": 0.0, "channel": "swipe"}
    strange |= {"device_days": None, "amount": 9000.0}
    reasons = usual.reasons(strange)
    assert {"country_days", "amount"} <= {one.feature for one in reasons}
    assert all(usual.at_least(one.feature, strange[one.feature])[1] <= RARE for one in reasons)
    assert [one.share for one in reasons] == sorted((one.share for one in reasons), reverse=True)


def test_an_ordinary_payment_needs_no_reasons(fitted, columns) -> None:
    usual, scores = fitted
    assert usual.reasons(row(columns, int(np.argmin(scores)))) == []


def test_how_rare_a_value_is(fitted, columns) -> None:
    usual, _ = fitted
    amounts = columns["amount"]
    side, share = usual.at_least("amount", 200.0)
    assert side == "high"
    assert share == pytest.approx((amounts >= 200).mean(), abs=0.005)
    side, share = usual.at_least("country_days", 0.0)
    assert (side, share) == ("low", pytest.approx((columns["country_days"] == 0).mean()))
    assert usual.at_least("minutes_since_last", None) == ("same", pytest.approx(0.02))
    assert usual.at_least("channel", "swipe")[1] == columns["channel"].count("swipe") / PAYMENTS
    assert usual.at_least("category", "lottery") == ("same", 0.0)
    assert usual.at_least("amount", 1e6) == ("high", 0.0)


def test_three_digits_are_kept() -> None:
    values = np.array([0.0, 0.012345, 1.0, 99.96, 1234.5])
    expected = [0, 0.0123, 1, 100, 1230]
    np.testing.assert_allclose(three_digits(values), expected, rtol=1e-6, atol=1e-9)


@pytest.mark.parametrize(
    ("paid_at", "expected"),
    [
        ("2026-02-15T23:59Z", False),
        ("2026-02-16T00:00Z", True),
        ("2026-03-03T23:59Z", True),
        ("2026-03-04T00:00Z", False),
    ],
)
def test_a_forest_judges_its_own_days_and_the_two_after_them(paid_at: str, expected: bool) -> None:
    days = date(2026, 2, 16), date(2026, 3, 1)
    assert knows(*days, datetime.fromisoformat(paid_at)) is expected
