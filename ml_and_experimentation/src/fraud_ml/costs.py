"""What a decision costs, and the alert rule that follows from it."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np


@dataclass(frozen=True, slots=True)
class CostPolicy:
    """Costs in euros. Both are assumptions of this project. A bank has them in its books."""

    review_cost: float = 5.0  # an analyst's minutes and a call
    fraud_fee: float = 25.0  # what a fraud costs on top of its amount

    def expected_loss(self, probability: np.ndarray, amount: np.ndarray) -> np.ndarray:
        """Average loss of letting the payment through."""
        return probability * (amount + self.fraud_fee)

    def alerts(self, probability: np.ndarray, amount: np.ndarray) -> np.ndarray:
        """Alert when letting the payment through costs more than a review."""
        return self.expected_loss(probability, amount) > self.review_cost

    def losses(self, is_fraud: np.ndarray, amount: np.ndarray, alerts: np.ndarray) -> np.ndarray:
        """Cost of each payment. An alert costs a review and stops the loss."""
        return np.where(alerts, self.review_cost, np.where(is_fraud, amount + self.fraud_fee, 0.0))

    def best_cutoff(
        self, is_fraud: np.ndarray, amount: np.ndarray, probability: np.ndarray
    ) -> float:
        """The single probability cutoff with the lowest cost on the given payments."""
        order = np.argsort(-probability, kind="stable")
        fraud_loss = np.where(is_fraud, amount + self.fraud_fee, 0.0)[order]
        # total[i] is the cost of alerting on the i highest probabilities.
        total = fraud_loss.sum() - np.r_[0.0, np.cumsum(fraud_loss)]
        total += self.review_cost * np.arange(len(total))
        ranked = probability[order]
        last_of_tie = np.r_[True, ranked[1:] != ranked[:-1], True]
        best = int(np.flatnonzero(last_of_tie)[np.argmin(total[last_of_tie])])
        return float(ranked[best]) if best < len(ranked) else 0.0
