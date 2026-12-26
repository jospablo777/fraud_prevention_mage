from data_synthesizer.publisher import Progress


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
