"""The scorecard in the file must say what the fitted model says."""

import itertools
import json

import numpy as np
import pytest

from fraud_ml.export import card, dumps, versions
from fraud_ml.history import Days
from fraud_ml.recipes import NAMES, columns, thin
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.scorecard import Scorecard, Versions


@pytest.fixture(scope="module")
def content(model, rows):
    return card(model, rows, name="test", version="1", policy={"review_cost": 5, "fraud_fee": 25})


def test_the_file_gives_the_probabilities_of_the_model(model, content, rows) -> None:
    read = Scorecard(json.loads(dumps(content)))
    asked = rows.select(FEATURES)
    expected = model.predict_proba(asked.to_pandas())[:, 1]
    found = read.probability(read.points(columns(asked)))
    np.testing.assert_allclose(found, expected, rtol=2e-3)


def test_a_value_that_training_never_saw_counts_as_none_of_the_known(content, rows) -> None:
    strange = rows.head(1).select(FEATURES).to_dicts()[0] | {"category": "lottery"}
    read = Scorecard(content)
    [points] = read.by_feature(read.points([strange]))
    assert points[read.features.index("category")] == 0


def test_shares_and_importance_describe_the_payments(content, rows) -> None:
    single = [term for term in content["terms"] if len(term["axes"]) == 1]
    assert {term["axes"][0]["feature"] for term in single} == set(FEATURES)
    for term in single:
        [axis] = term["axes"]
        assert sum(axis["shares"]) == pytest.approx(1, abs=1e-3)
        missing = rows[axis["feature"]].null_count() / len(rows)
        assert axis["shares"][0] == pytest.approx(missing, abs=1e-6)
        points = np.abs(np.array(term["points"]))
        assert term["importance"] == pytest.approx(points @ np.array(axis["shares"]), abs=1e-3)


def test_neighbouring_ranges_have_different_points(content) -> None:
    for term in content["terms"]:
        if len(term["axes"]) == 1 and term["axes"][0]["feature"] not in NAMES:
            ranges = term["points"][1:-1]
            assert len(ranges) == len(term["axes"][0]["cuts"]) + 1
            assert all(one != other for one, other in itertools.pairwise(ranges))


def test_the_scorecard_is_the_mean_of_its_versions(model, content, rows) -> None:
    read = Scorecard(content)
    each = Versions(read, versions(model, read.version)).probability(columns(rows))
    assert each.shape == (len(rows), 8)
    together = np.log(each / (1 - each)).mean(axis=1)
    points = read.points(columns(rows))
    np.testing.assert_allclose(together, read.base + points.sum(axis=1), atol=0.005)


def test_versions_of_another_scorecard_are_refused(model, content) -> None:
    with pytest.raises(ValueError, match="scorecard 2, but it is 1"):
        Versions(Scorecard(content), versions(model, "2"))


def test_thinning_keeps_all_fraud_and_the_weight_of_the_rest(rows) -> None:
    days = Days(rows)
    features, labels, weights = thin(days, days.is_fraud)
    assert labels.sum() == days.is_fraud.sum()
    assert len(features) == len(labels) < len(days)
    assert weights.sum() == pytest.approx(len(days), rel=0.05)
