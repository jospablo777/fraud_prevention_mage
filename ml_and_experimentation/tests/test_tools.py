"""What is measured about CatBoost's tools, on a small bank."""

import numpy as np
import pytest
from conftest import BANK, DAYS

from fraud_ml import tools
from fraud_ml.costs import CostPolicy
from fraud_ml.history import Days, pick, table
from fraud_ml.recipes import second_opinion, thin
from fraud_prevention_pipeline.scorecard import current


@pytest.fixture(scope="module")
def trees(rows):
    days = Days(rows)
    return second_opinion(*thin(days, days.is_fraud), iterations=20)


def test_reasons_are_compared_by_their_order() -> None:
    one = np.array([[3.0, 2.0, 1.0, 0.0], [3.0, 2.0, 1.0, 0.0]])
    other = np.array([[3.0, 1.0, 2.0, 0.0], [0.0, 2.0, 1.0, 3.0]])
    assert tools._alike(one, one) == {"first": 1, "first_three": 1}
    assert tools._alike(one, other) == {"first": 0.5, "first_three": round(5 / 6, 4)}


def test_every_tool_gets_a_time(trees, rows, monkeypatch) -> None:
    monkeypatch.setattr(tools, "MANY", 200)
    monkeypatch.setattr(tools, "ROUNDS", 1)
    days = Days(rows)
    found = tools.times(trees, days, days, days.is_fraud)
    assert len(found) == 14
    assert all(spent > 0 for one in found.values() for spent in one.values())


def test_pairs_are_counted_once(trees, rows) -> None:
    found = tools.pairs(trees, Days(rows))
    for name in ("by_trees", "by_alerts"):
        assert len({frozenset(pair) for pair in found[name]}) == len(found[name]) == tools.PAIRS
    assert 0 <= found["in_common"] <= tools.PAIRS
    assert found["never_by_trees"] == ["channel", "category"]


def test_directions_are_forced_together_and_alone(rows, monkeypatch) -> None:
    monkeypatch.setattr(tools, "second_opinion", _small)
    monkeypatch.setattr(tools, "DIRECTIONS", {"times_usual_amount": 1, "shop_days": -1})
    days = Days(rows)
    found = tools.directions(days, days.is_fraud, days)
    # The direction for the shop is a wrong one, so only the amount is left without it.
    assert found["all_but_the_wrong_ones"] == found["alone"]["times_usual_amount"]
    assert found["none"] > 0


def test_a_range_of_more_models_is_wider(rows, monkeypatch) -> None:
    """The scorecard plays the truth, and its own alerts are the payments to judge."""
    monkeypatch.setattr(tools, "second_opinion", _small)
    monkeypatch.setattr(tools, "MODELS", 3)
    days = Days(rows)
    found = tools.ranges(current(), days, pick(rows, range(DAYS - 2, DAYS)))
    assert list(found) == [
        "virtual_ensembles",
        "virtual_ensembles_with_posterior_sampling",
        "eight_models",
    ]
    assert all(0 <= one["holds_the_truth"] <= 1 for one in found.values())
    assert all(one["median_width"] > 0 for one in found.values())
    assert all(low <= high for one in found.values() for low, _, high in one["examples"])


def _small(*rows, **options):
    return second_opinion(*rows, **options | {"iterations": 20})


def test_neighbors_are_closed_cases_of_other_cards(trees, monkeypatch) -> None:
    small = {name: value for name, value in BANK.items() if name != "fraud_share"}
    monkeypatch.setattr(
        tools, "table", lambda days, first, seed: table(days, first, seed=seed, **small)
    )
    monkeypatch.setattr(tools, "CLOSEST", 3)
    found = tools.similar(trees, current(), CostPolicy(review_cost=0.01), seeds=[1])
    assert list(found) == [
        "score",
        "points_of_the_scorecard",
        "shap_values_of_the_trees",
        "leaves_of_the_trees",
    ]
    assert all(0 <= error < 1 for error in found.values())
