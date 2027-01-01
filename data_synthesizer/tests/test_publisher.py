from types import SimpleNamespace

import pytest

from data_synthesizer import publisher
from data_synthesizer.publisher import KafkaPublisher, Progress


class BusyBroker:
    """A consumer whose broker holds two clocks and needs its time to send them."""

    empty_answers = 3

    def __init__(self, **_: object) -> None:
        self.offset = 0

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    def assign(self, _: object) -> None: ...

    async def seek_to_beginning(self, _: object) -> None: ...

    async def end_offsets(self, partitions: list) -> dict:
        return dict.fromkeys(partitions, 2)

    async def position(self, _: object) -> int:
        return self.offset

    async def getmany(self, partition: object, **_: object) -> dict:
        if self.empty_answers:
            self.empty_answers -= 1
            return {}
        self.offset += 1
        return {partition: [SimpleNamespace(value=b'{"time_ms": %d}' % self.offset)]}


async def test_a_slow_answer_is_no_empty_topic(settings, monkeypatch) -> None:
    """Without its clock the simulator would send all payments a second time."""
    monkeypatch.setattr(publisher, "AIOKafkaConsumer", BusyBroker)
    assert await KafkaPublisher(settings)._read_clock() == {"time_ms": 2}


async def test_a_clock_that_does_not_come_is_an_error(settings, monkeypatch) -> None:
    monkeypatch.setattr(publisher, "AIOKafkaConsumer", BusyBroker)
    monkeypatch.setattr(publisher, "CLOCK_SECONDS", -1)
    with pytest.raises(TimeoutError, match="did not send the clock"):
        await KafkaPublisher(settings)._read_clock()


def test_the_slowest_partition_decides() -> None:
    progress = Progress()
    progress.sent(100, {"0": 10, "1": 5})
    progress.sent(200, {"0": 20, "1": 9})
    progress.sent(300, {"0": 30, "1": 9})
    assert progress.read({"0": 30, "1": 4}) is None
    assert progress.read({"0": 30, "1": 5}) == 100
    assert progress.read({"0": 30, "1": 5}) is None
    assert progress.read({"0": 30, "1": 9}) == 300


def test_a_group_without_offsets_has_read_nothing() -> None:
    progress = Progress()
    progress.sent(100, {"2": 1})
    assert progress.read({}) is None


def test_times_without_payments_take_no_memory() -> None:
    progress = Progress()
    for time_ms in range(1000):
        progress.sent(time_ms, {"0": 7})
    assert len(progress._unread) == 1
    assert progress.read({"0": 7}) == 999
