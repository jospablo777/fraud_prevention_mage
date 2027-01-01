"""The second opinion and what is measured about it."""

import numpy as np
import pytest
from conftest import DAYS

from fraud_ml import checks
from fraud_ml.history import Days, pick
from fraud_ml.recipes import read_trees, second_opinion, thin
from fraud_prevention_pipeline.features import FEATURES


@pytest.fixture(scope="module")
def trees(rows):
    days = Days(rows)
    return second_opinion(*thin(days, days.is_fraud))


def test_the_same_training_gives_the_same_file(trees, rows, tmp_path) -> None:
    days = Days(rows)
    again = second_opinion(*thin(days, days.is_fraud))
    files = []
    for number, one in enumerate((trees, again)):
        checks.name_version(one, "1")
        one.save_model(tmp_path / str(number))
        files.append((tmp_path / str(number)).read_bytes())
    assert files[0] == files[1]
    assert trees.get_metadata()["version"] == "1"
    assert {*trees.feature_names_} == {*FEATURES}


def test_the_trees_give_reasons_for_each_category(trees, rows) -> None:
    """Without numbers made from categories, the fraud of a category moves only its own reason."""
    assert trees.get_param("one_hot_max_size") >= rows["category"].n_unique()
    probability = read_trees(trees)(rows)
    assert probability.shape == (len(rows),)
    assert 0 <= probability.min() < probability.max() <= 1


def test_every_alert_is_counted_once_per_check(rows) -> None:
    days = Days(rows)
    probability = np.where(days.is_fraud, 0.7, 0.001)
    probability[:50] = 0.2
    alerts = probability > 0.1
    answer = np.arange(len(days)) % 3
    found = checks.by_answer(days, probability, alerts, answer, range(3))
    assert sum(one["alerts"] for one in found) == alerts.sum()
    assert sum(one["fraud"] for one in found) == days.is_fraud[alerts].sum()
    assert {one["level"] for one in found} == {"medium", "high"}
    assert all(one["mean_probability"] == 0.7 for one in found if one["level"] == "high")


def test_wrong_labels_are_counted_against_the_truth(rows, monkeypatch) -> None:
    training, validation = pick(rows, range(DAYS - 4)), pick(rows, range(DAYS - 4, DAYS))
    monkeypatch.setattr(checks, "TEST", range(DAYS, DAYS + 1))
    monkeypatch.setattr(checks, "FIRST", (5, 10**6))
    found = checks.influence(training, training.is_fraud, validation)
    reported, truth = training.reported(), training.is_fraud
    wrong = found["wrong_labels"]
    assert wrong["fraud"]["all"] == (reported & ~truth).sum()
    assert 0 < wrong["genuine"]["all"] <= (~reported & truth).sum()
    for one in wrong.values():
        assert one["by_object_importance"][-1] == one["by_distance"][-1] == one["all"]
    assert len(found["examples"]) == checks.EXAMPLES
    for one in found["examples"]:
        assert one["after_review"] == one["truth"]  # the labels given here are the truth
        assert set(one["values"]) == set(FEATURES)
