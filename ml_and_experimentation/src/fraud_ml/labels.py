"""What the training knows about past payments, and how a review makes it better.

A bank does not see the truth. It has the reports of its cardholders: some frauds are never
reported, some reports come after the training, and a few are wrong. A first model finds the
labels that look out of place, and analysts settle those cases with a call. The final model
trains on the corrected labels.

Finding wrong labels with the predictions of a model that did not see them is the idea of
Northcutt et al. (2021), Confident Learning: Estimating Uncertainty in Dataset Labels,
https://arxiv.org/abs/1911.00068. They derive the limits from the data. Here they are fixed.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from fraud_ml.history import Days
from fraud_ml.recipes import boosted_trees, thin

FOLDS = 3
SUSPICIOUS = 0.5  # an unreported payment with a higher probability gets a call
DOUBTFUL = 0.001  # so does a report about a payment with a lower one


@dataclass(frozen=True, slots=True)
class Review:
    """Labels after the review, and what the review looked at."""

    labels: np.ndarray
    suspicious: np.ndarray
    doubtful: np.ndarray

    def summary(self, days: Days) -> dict[str, int]:
        fraud, reported = days.is_fraud, days.reported()
        return {
            "fraud": int(fraud.sum()),
            "reported": int(reported.sum()),
            "reported_wrongly": int((reported & ~fraud).sum()),
            "suspicious": int(self.suspicious.sum()),
            "suspicious_and_fraud": int((self.suspicious & fraud).sum()),
            "doubtful": int(self.doubtful.sum()),
            "doubtful_and_genuine": int((self.doubtful & ~fraud).sum()),
            "labelled_after_review": int(self.labels.sum()),
            "wrong_after_review": int((self.labels != fraud).sum()),
        }


def review(days: Days) -> Review:
    """Correct the labels of the payments that a first model finds odd.

    The first model judges each card with the other cards' reports only. It would believe a
    wrong label that it was trained on.
    """
    reported = days.reported()
    fold = days.rows["card"].to_numpy() % FOLDS
    probability = np.zeros(len(days))
    for number in range(FOLDS):
        held_out = fold == number
        predict = boosted_trees(*thin(days.keep(~held_out), reported[~held_out]))
        probability[held_out] = predict(days.keep(held_out).rows)
    suspicious = ~reported & (probability > SUSPICIOUS)
    doubtful = reported & (probability < DOUBTFUL)
    settled = suspicious | doubtful
    return Review(np.where(settled, days.is_fraud, reported), suspicious, doubtful)
