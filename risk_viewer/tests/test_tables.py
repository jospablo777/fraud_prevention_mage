"""The tables of the scorecard as rows for the charts."""

import itertools

import pytest

from fraud_prevention_pipeline.explanations import NAMES
from fraud_prevention_pipeline.features import CATEGORIES, FEATURES
from fraud_prevention_pipeline.scorecard import current
from risk_viewer import tables

NUMBERS = [name for name in FEATURES if name not in ("channel", "category")]


@pytest.mark.parametrize("feature", NUMBERS)
def test_a_curve_gives_the_points_of_the_scorecard(feature: str) -> None:
    curve, spread = tables.steps(feature)
    [term] = [term for term in current().terms if term.name == feature]
    starts = [row["value"] for row in curve]
    assert starts == sorted(starts)
    middle = [(low + high) / 2 for low, high in itertools.pairwise(starts)]
    points = term.points[term.axes[0].places(middle)].tolist()
    assert points == [row["points"] for row in curve[:-1]]
    present = 1 - tables.shares_of(feature)[0]
    assert sum(row["share"] for row in spread) == pytest.approx(present, abs=1e-3)


def test_names_come_with_their_points() -> None:
    rows = tables.named("category")
    assert {row["name"].replace(" ", "_") for row in rows} == set(CATEGORIES)
    assert [row["points"] for row in rows] == sorted((r["points"] for r in rows), reverse=True)


def test_pairs_show_every_cell_that_a_payment_can_reach() -> None:
    assert tables.pairs()
    for features, term in tables.pairs().items():
        shape = len(term["points"]) - 1, len(term["points"][0]) - 1  # the last: unknown names
        missing = [bool(tables.shares_of(feature)[0]) for feature in features]
        reached = [size - (not gap) for size, gap in zip(shape, missing, strict=True)]
        cells = tables.grid(term)
        assert len(cells) == reached[0] * reached[1], features
        assert ("none" in {cell["first"] for cell in cells}) == missing[0]


def test_a_table_of_two_features_has_one_name() -> None:
    name = tables.name_of(("travel_kmh", "device_days"))
    assert name == "Travel speed and days with the device"


def test_importance_names_every_table_once() -> None:
    names = [row["name"] for row in tables.importance()]
    assert len(names) == len(set(names)) == len(current().terms)


def test_payments_of_one_kind_have_drifted(lake) -> None:
    recent = lake.columns(FEATURES, lake.now().replace(hour=0))
    rows = tables.drift(recent)
    assert {row["name"] for row in rows} == set(NAMES.values())
    assert rows[0]["index"] > 0.25
    assert tables.drift(recent.slice(0, 0)) == []
