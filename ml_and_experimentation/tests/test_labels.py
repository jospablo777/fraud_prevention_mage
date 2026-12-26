"""The review of the labels, with a first model whose opinion is known."""

import numpy as np

from fraud_ml import labels
from fraud_ml.history import Days
from fraud_prevention_pipeline.features import FEATURES


def test_only_odd_labels_get_a_call(monkeypatch, rows) -> None:
    days = Days(rows)
    fraud, reported = days.is_fraud, days.reported()
    asked = []

    def first_model(features, known, weights):
        assert features.columns == list(FEATURES)
        assert len(weights) == len(known)
        asked.append(len(known))
        # It finds the expensive payments odd, and no doubt in the cheap ones.
        return lambda held_out: np.where(held_out["amount"].to_numpy() > 200, 0.9, 0.0001)

    monkeypatch.setattr(labels, "boosted_trees", first_model)
    review = labels.review(days)
    expensive = days.amount > 200
    assert len(asked) == labels.FOLDS
    assert (review.suspicious == (~reported & expensive)).all()
    assert (review.doubtful == (reported & ~expensive)).all()
    settled = review.suspicious | review.doubtful
    assert (review.labels[settled] == fraud[settled]).all()
    assert (review.labels[~settled] == reported[~settled]).all()


def test_the_summary_counts_the_labels_that_stay_wrong(rows) -> None:
    days = Days(rows)
    nobody = np.zeros(len(days), bool)
    summary = labels.Review(days.reported(), nobody, nobody).summary(days)
    never_reported = summary["fraud"] - (summary["reported"] - summary["reported_wrongly"])
    assert summary["wrong_after_review"] == never_reported + summary["reported_wrongly"]
