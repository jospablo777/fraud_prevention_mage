"""The metrics against scikit-learn and against counts by hand."""

import numpy as np
import pytest
from sklearn.metrics import average_precision_score

from fraud_ml import evaluate
from fraud_ml.costs import CostPolicy


@pytest.fixture
def scored() -> tuple[np.ndarray, np.ndarray]:
    rng = np.random.default_rng(5)
    fraud = rng.random(3000) < 0.05
    seen = 0.3 * (fraud & (rng.random(3000) < 0.7))
    return fraud, np.round(np.clip(seen + rng.beta(1, 8, 3000), 0, 1), 2)  # with ties


def test_average_precision_is_that_of_scikit_learn(scored) -> None:
    fraud, probability = scored
    [found] = evaluate.average_precision(fraud, probability)
    assert found == pytest.approx(average_precision_score(fraud, probability))


def test_a_weight_counts_a_payment_as_often_as_it_says(scored) -> None:
    fraud, probability = scored
    weights = np.random.default_rng(6).integers(0, 4, len(fraud))
    [found] = evaluate.average_precision(fraud, probability, weights[None].astype(float))
    repeated = np.repeat(np.arange(len(fraud)), weights)
    assert found == pytest.approx(average_precision_score(fraud[repeated], probability[repeated]))


def test_intervals_hold_the_value_they_belong_to(scored) -> None:
    fraud, probability = scored
    amount, cards = np.full(len(fraud), 20.0), np.arange(len(fraud)) // 6
    alerts = CostPolicy().alerts(probability, amount)
    found = evaluate.evaluate(fraud, amount, probability, alerts, CostPolicy(), cards)
    assert found["precision"] == pytest.approx(fraud[alerts].mean(), abs=1e-4)
    assert found["recall"] == pytest.approx(alerts[fraud].mean(), abs=1e-4)
    for name in ("average_precision", "precision", "recall", "cost"):
        low, high = found[f"{name}_95"]
        assert low < found[name] < high, name


def test_the_bands_of_reliability_hold_every_payment_once(scored) -> None:
    fraud, probability = scored
    bands = evaluate.reliability(fraud, probability)
    assert sum(band["payments"] for band in bands) == len(fraud)
    assert sum(band["fraud"] for band in bands) == fraud.sum()


def test_the_curve_falls_from_the_left_to_the_right(scored) -> None:
    curve = evaluate.curve(*scored)
    assert (curve["recall"][0], curve["recall"][-1]) == (0, 1)
    assert curve["precision"] == sorted(curve["precision"], reverse=True)
