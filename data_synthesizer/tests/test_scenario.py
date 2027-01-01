import dataclasses
import re
from pathlib import Path

import numpy as np
import pytest
import yaml
from conftest import CONTRACTS, MemoryPublisher
from pydantic import ValidationError

from data_synthesizer.changes import KINDS, Change
from data_synthesizer.rhythm import day_start
from data_synthesizer.runner import Runner
from data_synthesizer.scenario import Scenario, files, saved, schema
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import LIVE_DAY, Incident, Simulation

FOLDER = Path(__file__).resolve().parents[2] / "scenarios"
LESSONS = files(FOLDER)

TEXT = """
title: Two things
bank: {seed: 7, cards: 1500}
speed: 300
skip_days: 4
changes:
  - {kind: fraud_wave, first_day: 2, last_day: 3, strength: 0.5}
  - {kind: price_rise, shape: gradual, days: 6}
incidents:
  - {kind: number_leak, day: 2, hour: 14.5, attacks: 9}
  - {kind: malformed, day: 1, hour: 2}
"""


@pytest.fixture
def folder(tmp_path) -> Path:
    (tmp_path / "two.yaml").write_text(TEXT)
    return tmp_path


def test_the_contract_is_up_to_date() -> None:
    """If not: python -m data_synthesizer.scenario > ../contracts/scenario.schema.json"""
    assert (CONTRACTS / "scenario.schema.json").read_text() == schema()


@pytest.mark.parametrize("name", LESSONS)
def test_every_lesson_fits_the_contract_and_explains_itself(name, contract) -> None:
    text = LESSONS[name].read_text()
    contract("scenario").validate(yaml.safe_load(text))
    lesson = Scenario.read(text)
    assert lesson.story
    assert lesson.task
    assert lesson.answer
    assert not lesson.bank.model_dump(exclude_none=True), "a lesson must run on any bank"


def test_the_example_in_the_documentation_fits_the_contract(contract) -> None:
    page = (FOLDER.parent / "docs/monitoring-lab.md").read_text()
    [example] = re.findall(r"```yaml\n(.*?)```", page, re.DOTALL)
    contract("scenario").validate(yaml.safe_load(example))
    assert len(Scenario.read(example).changes) == 2


def test_days_and_hours_become_those_of_the_simulation() -> None:
    scenario = Scenario.read(TEXT)
    assert scenario.changes_from(56) == [
        Change("fraud_wave", 57, 0.5, end_day=59),
        Change("price_rise", 56, shape="gradual", days=6),
    ]
    leak, broken = scenario.incidents_from(LIVE_DAY)
    assert np.datetime64(leak.start_ms, "ms") == np.datetime64("2026-03-03T14:30")
    # A simulated day begins at 04:00, so its two o'clock is on the next date.
    assert np.datetime64(broken.start_ms, "ms") == np.datetime64("2026-03-03T02:00")


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("title: [", "no YAML"),
        ("story: No title", "title: Field required"),
        ("{title: a, changes: [{kind: flood}]}", "changes.0.kind"),
        ("{title: a, changes: [{kind: price_rise, strong: 1}]}", "changes.0.strong"),
        ("{title: a, changes: [{kind: price_rise, first_day: 3, last_day: 2}]}", "before"),
    ],
)
def test_a_mistake_is_named_with_its_place(text, message) -> None:
    with pytest.raises(ValueError, match=message):
        Scenario.read(text)


def test_a_saved_bank_makes_the_same_payments() -> None:
    bank = Simulation(seed=3, cards=1_000)
    bank.changes = [Change("fraud_wave", 57, 0.5), Change("price_rise", 58, end_day=58)]
    bank.incidents = [Incident("number_leak", 1_772_600_000_123, 5, 60)]
    text = saved("", bank, history_days=7, speed=60)
    scenario = Scenario.read(text)
    copy = Simulation(**scenario.bank.model_dump(exclude_none=True, exclude={"history_days"}))
    copy.changes = scenario.changes_from(LIVE_DAY)
    copy.incidents = scenario.incidents_from(LIVE_DAY)
    assert copy.incidents == bank.incidents
    for day in (57, 58):
        for ours, theirs in zip(
            dataclasses.astuple(bank.payments(day)),
            dataclasses.astuple(copy.payments(day)),
            strict=True,
        ):
            np.testing.assert_array_equal(ours, theirs)


def test_a_saved_bank_may_have_run_for_years() -> None:
    day = LIVE_DAY + 3_000
    late, hour = day_start(day) + 86_400_000 - 1, 3_600_000
    bank = Simulation(cards=1_000, payments_per_day=20)
    bank.changes = [
        Change("price_rise", LIVE_DAY, end_day=LIVE_DAY + 1),
        Change("fraud_wave", day, 0.01, "recurring", 90, end_day=day + 400),
        Change("game_credits", day, end_day=day - 1),
        Change("slow_reports", day, end_day=day),
    ]
    bank.incidents = [
        Incident("malformed", day_start(LIVE_DAY), 1, 1),
        Incident("remote_access", late - 4 * hour, 2_000, 1_440),
        Incident("remote_access", late, 2_000, 1_440),
    ]
    scenario = Scenario.read(saved("Old", bank, history_days=56, speed=100_000))
    assert scenario.incidents_from(LIVE_DAY) == bank.incidents
    assert scenario.changes_from(LIVE_DAY) == bank.changes[:2]


def test_a_saved_bank_keeps_the_secret_of_a_hidden_change() -> None:
    bank = Simulation(cards=1_000, changes=[Change("fraud_wave", 57, hidden=True)])
    text = saved("", bank, history_days=7, speed=60)
    assert "Hidden changes left out: 1" in text
    assert "fraud_wave" not in text


@pytest.mark.usefixtures("settings")
def test_a_variable_wins_over_the_scenario(folder, monkeypatch) -> None:
    monkeypatch.setenv("SCENARIO", "two")
    monkeypatch.setenv("SCENARIOS_FOLDER", str(folder))
    assert (Settings().seed, Settings().cards) == (7, 1_500)
    monkeypatch.setenv("SEED", "2")
    assert (Settings().seed, Settings().cards) == (2, 1_500)
    monkeypatch.setenv("SCENARIO", "three")
    with pytest.raises(ValidationError, match=r"no scenario three\. It has: two"):
        Settings()


@pytest.mark.usefixtures("settings")
def test_a_bank_that_the_containers_have_no_memory_for_is_refused(monkeypatch) -> None:
    monkeypatch.setenv("CARDS", "60000")
    assert Settings().cards == 60_000
    monkeypatch.setenv("PAYMENTS_PER_DAY", "2.6")
    with pytest.raises(ValidationError, match="A bank has 150,000 payments a day at most"):
        Settings()
    monkeypatch.setenv("CARDS", "60001")
    with pytest.raises(ValidationError, match="less than or equal to 60000"):
        Settings()


async def test_the_first_start_loads_the_scenario_and_a_restart_does_not(folder) -> None:
    settings = Settings(scenario="two", scenarios_folder=folder, history_days=0)
    publisher = MemoryPublisher()
    runner = Runner(Simulation(cards=1_500, seed=7), publisher, settings)
    runner._resume(await publisher.start())
    assert [change.start_day for change in runner.simulation.changes] == [57, 56]
    assert runner.live_from == Runner(runner.simulation, publisher, settings).live_from + 4 * (
        86_400_000
    )
    assert (runner.clock.speed, runner.scenario) == (300, "Two things")
    await runner._advance()

    again = Runner(Simulation(cards=1_500, seed=7), publisher, settings)
    again._resume(await publisher.start())
    assert again.simulation.changes == runner.simulation.changes
    assert again.simulation.incidents == runner.simulation.incidents
    assert again.scenario == "Two things"


def test_a_scenario_replaces_what_is_in_force(settings) -> None:
    runner = Runner(Simulation(cards=1_000), MemoryPublisher(), settings)
    day = runner.next_day
    runner.change(Change("fraud_wave", day - 5))
    runner.change(Change("price_rise", day + 5))
    runner.load(Scenario.read(TEXT))
    levels = [runner.simulation.levels(day + ahead) for ahead in range(20)]
    assert levels[0].fraud_wave == 0
    assert levels[1].fraud_wave == 0.5
    assert levels[5].price_rise == 1.0  # the scenario's own, grown in six days
    assert levels[2].price_rise == 0.5


@pytest.mark.parametrize("kind", [kind.name for kind in KINDS])
def test_every_kind_can_stand_in_a_file(kind) -> None:
    [change] = Scenario.read(f"{{title: a, changes: [{{kind: {kind}}}]}}").changes
    assert change.kind == kind
