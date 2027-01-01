from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from fraud_prevention_pipeline.stores import lake


@pytest.fixture
def one_payment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A lake with the columns that the macros of `lake` name."""
    now = datetime(2026, 3, 2, 12, tzinfo=UTC)
    table = pa.table({"event_time": [now], "event_date": ["2026-03-02"], "amount": [1.0]})
    write_deltalake(tmp_path / "lake" / "scored_payments", table, partition_by=["event_date"])
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    return tmp_path


@pytest.mark.usefixtures("one_payment")
def test_a_day_of_the_bank_starts_at_four() -> None:
    found = lake().execute("SELECT day FROM payments('2026-03-02', '2026-03-02')").fetchall()
    assert found == [(date(2026, 3, 2),)]
    yesterday = date(2026, 3, 2) - timedelta(days=1)
    assert not lake().execute("FROM payments($1, $1)", [yesterday]).fetchall()


def test_a_query_larger_than_its_memory_goes_on_from_disk(one_payment, monkeypatch) -> None:
    """A container runs the blocks in a folder where they may not write."""
    closed = one_payment / "closed"
    closed.mkdir(mode=0o555)
    monkeypatch.chdir(closed)
    connection = lake()
    connection.execute("SET memory_limit = '40MB'")
    [(rows,)] = connection.execute(
        "SELECT count(*) FROM (SELECT hash(range) AS x FROM range(8_000_000) ORDER BY x OFFSET 1)"
    ).fetchall()
    assert rows == 7_999_999
    assert not list(closed.iterdir())
