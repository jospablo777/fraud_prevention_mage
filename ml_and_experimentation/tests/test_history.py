"""The table of simulated days that every model learns from."""

import numpy as np
import polars as pl
from conftest import BANK, DAYS

from data_synthesizer.payments import GENUINE
from data_synthesizer.rhythm import day_start
from data_synthesizer.simulation import Simulation
from fraud_ml.history import Days, pick, table
from fraud_prevention_pipeline.features import FEATURES, observe


def test_the_features_are_those_of_a_replay_payment_by_payment(rows) -> None:
    simulation, profiles, expected = Simulation(**BANK), {}, {}
    for day in range(DAYS):
        payments = simulation.payments(day)
        for number, payment in zip(
            payments.number.tolist(), payments.messages(simulation.world), strict=True
        ):
            card = payment["card_id"]
            expected[number], profiles[card] = observe(profiles.get(card), payment)
    assert len(rows) == len(expected)
    for row in rows.sample(200, seed=1).to_dicts():
        assert {name: row[name] for name in FEATURES} == expected[row["number"]]


def test_a_replay_that_starts_later_begins_without_profiles(rows) -> None:
    first = DAYS - 3
    late = table(DAYS, first=first, **BANK)
    assert late["number"].to_list() == rows.filter(pl.col("day") >= first)["number"].to_list()
    assert late["history_days"].max() < 3 < rows["history_days"].max()


def test_reports_are_known_from_the_day_they_arrive(rows) -> None:
    days = Days(rows)
    known = [int(days.reported(by_day).sum()) for by_day in (0, DAYS, DAYS + 60)]
    assert known[0] == 0 < known[1] < known[2]
    waited = rows.filter(pl.col("reported_ms").is_not_null())
    assert (waited["reported_ms"] > waited["time_ms"]).all()


def test_days_are_picked_by_their_number(rows) -> None:
    some = pick(rows, range(4, 6))
    assert some.rows["day"].unique().sort().to_list() == [4, 5]
    assert some.rows["time_ms"].min() >= day_start(4)
    assert some.summary()["fraud"] == np.count_nonzero(some.rows["scheme"].to_numpy() != GENUINE)
