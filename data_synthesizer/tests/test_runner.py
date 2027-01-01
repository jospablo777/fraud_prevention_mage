"""The service must send every payment once, whatever happens to it or to Kafka."""

import asyncio
import threading
import time

import orjson
import pytest
from conftest import MemoryPublisher

from data_synthesizer import runner as runner_module
from data_synthesizer.changes import Change
from data_synthesizer.outbox import Outbox
from data_synthesizer.rhythm import day_of, day_start
from data_synthesizer.runner import Runner
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import LIVE_DAY, Incident, Simulation

HOUR_MS = 3_600_000


@pytest.fixture(autouse=True)
def short_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner_module, "FIRST_RETRY_SECONDS", 0.05)


def make_runner(settings: Settings, publisher: MemoryPublisher, seed: int = 1) -> Runner:
    return Runner(Simulation(seed, cards=settings.cards), publisher, settings)


async def until(condition, seconds: float = 10.0) -> None:
    async with asyncio.timeout(seconds):
        while not condition():
            await asyncio.sleep(0.01)


def expected_ids(
    settings: Settings, first_day: int, until_ms: int, *incidents: Incident
) -> list[str]:
    simulation, ids = Simulation(cards=settings.cards, incidents=list(incidents)), []
    day = first_day
    while day_start(day) <= until_ms:
        rows = simulation.payments(day)
        rows = rows[rows.time_ms <= until_ms]
        ids += [f"{number:016x}" for number in rows.number.tolist()]
        day += 1
    return ids


async def test_history_comes_first_and_then_live_payments(settings) -> None:
    settings.history_days, settings.speed = 1, 2_000
    runner = make_runner(settings, publisher := MemoryPublisher())
    assert not runner.live
    runner.start()
    await until(lambda: runner.live)
    assert all(message.time_ms < day_start(LIVE_DAY) for message in publisher.messages)
    began = time.monotonic()
    await asyncio.sleep(1.0)
    await runner.stop()
    # A day began to go out while nobody measured, so up to a second more may have passed.
    passed_ms = 1_000 * settings.speed * (time.monotonic() - began)
    assert 0.4 * passed_ms < runner.position - day_start(LIVE_DAY) < 1.5 * passed_ms
    assert publisher.payment_ids == expected_ids(settings, LIVE_DAY - 1, runner.position)
    assert runner.totals.payments == len(publisher.payment_ids)


async def test_it_waits_for_a_reader_that_is_far_behind(settings) -> None:
    settings.history_days, settings.reader_group = 20, "readers"
    runner = make_runner(settings, publisher := MemoryPublisher())
    publisher.reading = False
    limit = runner.position + 12 * HOUR_MS
    runner.start()
    await until(lambda: runner.waiting)
    assert runner.position == limit
    await asyncio.sleep(0.3)
    assert runner.position == limit
    publisher.reading = True
    await until(lambda: runner.position > limit + 48 * HOUR_MS)
    await runner.stop()
    assert publisher.payment_ids == expected_ids(settings, LIVE_DAY - 20, runner.position)


async def test_a_new_process_first_lets_its_readers_catch_up(settings) -> None:
    """It cannot know how far behind they were."""
    settings.history_days, settings.reader_group = 20, "readers"
    first = make_runner(settings, publisher := MemoryPublisher())
    first.start()
    await until(lambda: first.position > day_start(LIVE_DAY - 18))
    await first.stop()
    publisher.reading = False
    second = make_runner(settings, publisher)
    second.start()
    await until(lambda: second.waiting)
    assert second.position == first.position
    publisher.reading = True
    await until(lambda: second.position > first.position + 24 * HOUR_MS)
    await second.stop()
    assert publisher.payment_ids == expected_ids(settings, LIVE_DAY - 20, second.position)


class SteppedClock:
    """Shows the time it is given until it gets another one."""

    speed = 1e6

    def __init__(self) -> None:
        self.time_ms = 0

    def now(self) -> int:
        return self.time_ms

    def change(self, *, time_ms: int) -> None:
        self.time_ms = time_ms


async def test_a_payment_on_the_border_of_two_batches_is_sent(settings) -> None:
    """Batches that end exactly when somebody pays, and at the end of a day."""
    settings.history_days = 0
    runner = make_runner(settings, publisher := MemoryPublisher())
    runner.clock = clock = SteppedClock()
    today = runner.simulation.payments(LIVE_DAY).time_ms
    tomorrow = runner.simulation.payments(LIVE_DAY + 1).time_ms
    midnight = day_start(LIVE_DAY + 1)
    for moment in [*today[::7], today[-1], midnight - 1, midnight, *tomorrow[:20]]:
        clock.change(time_ms=int(moment))
        while runner.position < moment:
            await runner._advance()
    assert publisher.payment_ids == expected_ids(settings, LIVE_DAY, int(tomorrow[19]))


async def test_an_outage_loses_nothing(settings) -> None:
    settings.history_days, settings.speed = 0, 5_000
    runner = make_runner(settings, publisher := MemoryPublisher())
    publisher.refuse = 3
    runner.start()
    await until(lambda: not runner.healthy)
    assert "no broker" in (runner.last_error or "")
    await until(lambda: runner.healthy and runner.totals.payments > 200)
    await runner.stop()
    assert runner.totals.publish_errors == 3
    assert publisher.payment_ids == expected_ids(settings, LIVE_DAY, runner.position)


async def test_a_lost_answer_repeats_nothing(settings) -> None:
    """Kafka stored the batch, but the simulator does not know."""
    settings.history_days, settings.speed = 0, 5_000
    runner = make_runner(settings, publisher := MemoryPublisher())
    runner.start()
    for _ in range(3):
        sent = len(publisher.messages)
        publisher.lose_answer = 1
        await until(lambda sent=sent: len(publisher.messages) > sent + 50)
    await runner.stop()
    assert runner.totals.publish_errors == 3
    assert publisher.payment_ids == expected_ids(settings, LIVE_DAY, runner.position)


async def test_another_process_goes_on_where_the_last_one_stopped(settings) -> None:
    settings.history_days, settings.speed = 0, 5_000
    publisher = MemoryPublisher()
    for _ in range(3):
        runner = make_runner(settings, publisher)
        runner.start()
        await until(lambda runner=runner: runner.totals.payments > 50)
        await runner.stop()
    assert publisher.payment_ids == expected_ids(settings, LIVE_DAY, runner.position)


async def test_another_simulation_does_not_continue_the_stream(settings) -> None:
    settings.history_days, settings.speed = 0, 5_000
    publisher = MemoryPublisher()
    first = make_runner(settings, publisher)
    first.start()
    await until(lambda: first.totals.payments > 0)
    await first.stop()
    sent = len(publisher.messages)
    second = make_runner(settings, publisher, seed=2)
    second.start()
    await until(lambda: not second.healthy)
    await second.stop()
    assert len(publisher.messages) == sent


async def test_a_long_pause_is_not_caught_up(settings) -> None:
    settings.history_days, settings.speed = 0, 60
    runner = make_runner(settings, MemoryPublisher())
    runner.start()
    await until(lambda: runner.totals.transactions > 2)
    runner.clock.change(time_ms=runner.position + 7_200_000)
    await asyncio.sleep(0.3)
    await runner.stop()
    assert runner.position < day_start(LIVE_DAY) + 120_000


async def test_an_incident_survives_a_restart(settings) -> None:
    settings.history_days, settings.speed = 0, 2_000
    publisher = MemoryPublisher()
    first = make_runner(settings, publisher)
    first.start()
    await until(lambda: first.totals.transactions > 2)
    fraud = first.totals.fraud
    incident = first.add("testing_campaign", attacks=200, minutes=30)
    await until(lambda: first.totals.fraud > fraud + 50)
    await first.stop()
    second = make_runner(settings, publisher)
    second.start()
    # A bot tries its cards within 40 minutes, and the last bot starts after 30.
    await until(lambda: second.position > incident.start_ms + 71 * 60_000)
    await second.stop()
    assert second.simulation.incidents == [incident]
    expected = expected_ids(settings, LIVE_DAY, second.position, incident)
    assert publisher.payment_ids == expected
    assert len(set(expected) - set(expected_ids(settings, LIVE_DAY, second.position))) >= 200


async def test_changes_survive_a_restart_as_they_were_altered(settings) -> None:
    settings.history_days, settings.speed = 0, 100_000
    publisher = MemoryPublisher()
    first = make_runner(settings, publisher)
    first.start()
    await until(lambda: first.totals.transactions > 2)
    number = first.change(Change("game_credits", first.next_day, hidden=True))
    start = first.simulation.changes[number].start_day
    await until(lambda: first.position > day_start(start) + HOUR_MS)
    first.alter(number, end_day=first.next_day)
    await until(lambda: first.position > day_start(start + 1) + HOUR_MS)
    await first.stop()
    second = make_runner(settings, publisher)
    second.start()
    await until(lambda: second.position > day_start(start + 2))
    await second.stop()
    change = Change("game_credits", start, end_day=start + 1, hidden=True)
    assert second.simulation.changes == [change]
    simulation = Simulation(cards=settings.cards, changes=[change])
    sent = [
        f"{number:016x}"
        for day in range(LIVE_DAY, start + 2)
        for number in simulation.payments(day).number.tolist()
    ]
    assert publisher.payment_ids[: len(sent)] == sent
    assert len(publisher.payment_ids) == len(set(publisher.payment_ids))


async def test_what_starts_before_kafka_answers_is_kept(settings) -> None:
    settings.history_days, settings.speed = 0, 5_000
    publisher = MemoryPublisher()
    first = make_runner(settings, publisher)
    first.change(Change("price_rise", LIVE_DAY + 1))
    first.start()
    await until(lambda: first.totals.transactions > 2)
    await first.stop()
    second = make_runner(settings, publisher)
    second.change(Change("fraud_wave", LIVE_DAY + 2))
    second.start()
    await until(lambda: second.totals.transactions > 2)
    await second.stop()
    kinds = [change.kind for change in second.simulation.changes]
    assert kinds == ["price_rise", "fraud_wave"]
    assert [change["kind"] for change in publisher.clock["changes"]] == kinds


def sent_as(publisher: MemoryPublisher, simulation: Simulation, until_ms: int) -> bool:
    """Did every payment go out once, with the amount that the bank has for it in the end?"""
    sent = [orjson.loads(one.value) for one in publisher.messages if one.topic == "payments"]
    expected = []
    for day in range(LIVE_DAY, day_of(until_ms) + 1):
        rows = simulation.payments(day)
        rows = rows[rows.time_ms <= until_ms]
        ids = [f"{number:016x}" for number in rows.number.tolist()]
        expected += zip(ids, (rows.cents / 100).tolist(), strict=True)
    return [(one["payment_id"], one["amount"]) for one in sent] == expected


@pytest.mark.parametrize("moment", ["in the middle of a day", "with the first batch of a day"])
async def test_what_starts_while_a_batch_is_on_its_way_begins_after_it(settings, moment) -> None:
    """During a skip a batch holds hours. An incident or a change lost a part of them."""
    settings.history_days, settings.speed = 0, 60
    runner = make_runner(settings, publisher := MemoryPublisher())

    def start_both() -> None:
        runner.add("number_leak", attacks=60, minutes=5)
        runner.change(Change("price_rise", runner.next_day))

    runner.skip(3)
    while moment != "in the middle of a day" and day_of(runner.time_ms) == LIVE_DAY:
        await runner._advance()
    publisher.meanwhile = start_both
    while not runner.live:
        await runner._advance()
    [incident], [change] = runner.simulation.incidents, runner.simulation.changes
    assert change.start_day == day_of(incident.start_ms) + 1
    assert sent_as(publisher, runner.simulation, runner.position)


async def test_what_starts_while_a_day_is_made_begins_after_the_next_batch(
    settings, monkeypatch
) -> None:
    settings.history_days = 0
    runner = make_runner(settings, publisher := MemoryPublisher())
    made, go_on = threading.Event(), threading.Event()

    class SlowOutbox(Outbox):
        @classmethod
        def of(cls, *bank: object) -> Outbox:
            outbox = Outbox.of(*bank)
            made.set()
            go_on.wait(10)
            return outbox

    monkeypatch.setattr(runner_module, "Outbox", SlowOutbox)
    runner.skip(1)
    step = asyncio.create_task(runner._advance())
    await until(made.is_set)
    runner.add("number_leak", attacks=60, minutes=5)
    go_on.set()
    await step
    while not runner.live:
        await runner._advance()
    assert sent_as(publisher, runner.simulation, runner.position)


async def test_an_incident_during_a_pause_starts_when_the_bank_goes_on(settings) -> None:
    settings.history_days, settings.speed = 0, 50_000
    runner = make_runner(settings, MemoryPublisher())
    runner.start()
    await until(lambda: runner.totals.transactions > 2)
    await runner.stop()
    await asyncio.sleep(0.2)  # almost three hours at this speed
    assert runner.add("number_leak", attacks=5, minutes=5).start_ms - runner.position < HOUR_MS


def test_nothing_starts_in_the_history(settings) -> None:
    """The monitoring takes the last two weeks of it as usual."""
    runner = make_runner(settings, MemoryPublisher())
    assert day_of(runner.position) < LIVE_DAY - settings.history_days
    assert runner.next_day == LIVE_DAY
    assert runner.add("number_leak", attacks=5, minutes=5).start_ms == day_start(LIVE_DAY)


async def test_a_new_process_finishes_a_skip_and_keeps_the_first_day(settings) -> None:
    settings.history_days = 1
    first = make_runner(settings, publisher := MemoryPublisher())
    first.skip(5)
    while first.position < day_start(LIVE_DAY + 1):
        await first._advance()
    settings.history_days = 7  # which cannot change any more
    second = make_runner(settings, publisher)
    second._resume(await publisher.start())
    assert not second.live
    assert second.live_from == day_start(LIVE_DAY + 5)
    assert second.history_days == 1


async def test_nothing_starts_before_the_day_that_kafka_tells(settings) -> None:
    settings.history_days = 0
    first = make_runner(settings, publisher := MemoryPublisher())
    first.skip(3)
    while not first.live:
        await first._advance()
    second = make_runner(settings, publisher)
    second.change(Change("price_rise", second.next_day))
    second.add("number_leak", attacks=5, minutes=5)
    second._resume(await publisher.start())
    [change], [incident] = second.simulation.changes, second.simulation.incidents
    assert change.start_day == second.next_day == LIVE_DAY + 3
    assert incident.start_ms == second.position


async def test_a_skip_publishes_whole_days_and_goes_on_live(settings) -> None:
    settings.history_days, settings.speed = 0, 60
    runner = make_runner(settings, publisher := MemoryPublisher())
    runner.start()
    await until(lambda: runner.totals.transactions > 2)
    runner.skip(2)
    assert not runner.live
    await until(lambda: runner.live)
    assert day_start(LIVE_DAY + 2) - 1 <= runner.position < day_start(LIVE_DAY + 2) + HOUR_MS
    sent = len(publisher.messages)
    await until(lambda: len(publisher.messages) > sent)
    await runner.stop()
    assert publisher.payment_ids == expected_ids(settings, LIVE_DAY, runner.position)
