"""The alert rule and what its decisions cost."""

import numpy as np
import pytest

from fraud_ml.costs import CostPolicy

POLICY = CostPolicy(review_cost=5.0, fraud_fee=25.0)


def test_an_alert_needs_an_expected_loss_above_a_review() -> None:
    probability, amount = np.array([0.04, 0.05, 0.01, 0.2]), np.array([100.0, 100.0, 474.9, 0.0])
    assert POLICY.expected_loss(probability, amount) == pytest.approx([5.0, 6.25, 4.999, 5.0])
    assert POLICY.alerts(probability, amount).tolist() == [False, True, False, False]


def test_a_missed_fraud_costs_its_amount_and_the_fee() -> None:
    fraud, amount = np.array([True, True, False, False]), np.array([100.0, 100.0, 50.0, 50.0])
    alerts = np.array([True, False, True, False])
    assert POLICY.losses(fraud, amount, alerts).tolist() == [5.0, 125.0, 5.0, 0.0]


def test_the_best_cutoff_has_the_lowest_cost_of_all() -> None:
    rng = np.random.default_rng(3)
    fraud, amount = rng.random(400) < 0.1, rng.gamma(1.0, 60.0, 400)
    probability = np.round(np.clip(0.4 * fraud + rng.normal(0.3, 0.15, 400), 0, 1), 2)  # with ties

    def cost(cutoff: float) -> float:
        return POLICY.losses(fraud, amount, probability > cutoff).sum()

    best = POLICY.best_cutoff(fraud, amount, probability)
    assert cost(best) == pytest.approx(min(cost(cutoff) for cutoff in [0.0, *probability]))
