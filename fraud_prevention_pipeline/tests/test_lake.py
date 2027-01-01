import os
import time
from pathlib import Path

import polars as pl
import pytest
from deltalake import DeltaTable, write_deltalake

from fraud_prevention_pipeline import lake


@pytest.fixture
def table(tmp_path) -> str:
    """Four days of ten small files each, as the stream writes them."""
    path = str(tmp_path / "scored_payments")
    for day in (7, 8, 9, 10):
        for part in range(10):
            frame = pl.DataFrame(
                {"payment_id": [f"{day}-{part}"], "event_date": [f"2026-01-{day:02d}"]}
            )
            write_deltalake(path, frame, mode="append", partition_by=["event_date"])
    return path


def test_old_days_go_and_small_files_merge(table) -> None:
    result = lake.maintain(table, keep_days=2)
    assert result["rows_expired"] == 20
    assert result["files_merged"] == 20
    assert result["files"] == 2
    kept = pl.read_delta(table)
    assert set(kept["event_date"]) == {"2026-01-09", "2026-01-10"}
    assert len(kept) == 20


def test_files_of_a_running_reader_survive(table) -> None:
    before = DeltaTable(table)
    lake.maintain(table, keep_days=2)
    assert len(pl.read_delta(table, version=before.version())) == 40


def test_running_twice_changes_nothing(table) -> None:
    lake.maintain(table, keep_days=2)
    second = lake.maintain(table, keep_days=2)
    assert (second["rows_expired"], second["files_merged"], second["files"]) == (0, 0, 2)


def test_a_payment_from_the_far_future_does_not_empty_the_lake(table) -> None:
    frame = pl.DataFrame({"payment_id": ["odd"], "event_date": ["2999-01-01"]})
    write_deltalake(table, frame, mode="append", partition_by=["event_date"])
    lake.maintain(table, keep_days=3)
    left = {f"2026-01-{day:02d}" for day in (8, 9, 10)}
    assert set(pl.read_delta(table)["event_date"]) == left | {"2999-01-01"}


def test_the_log_forgets_what_no_reader_needs(table) -> None:
    """Each run leaves a checkpoint, and the log begins at the newest one older than an hour."""
    log, paused = Path(table, "_delta_log"), DeltaTable(table)
    for run in range(6):
        write_deltalake(
            table,
            pl.DataFrame({"payment_id": [f"late-{run}"], "event_date": ["2026-01-10"]}),
            mode="append",
        )
        lake.maintain(table, keep_days=4)
        for file in log.iterdir():  # twenty-five minutes pass
            os.utime(file, (time.time(), file.stat().st_mtime - 1500))
    checkpoints = sorted(log.glob("*.checkpoint.parquet"))
    assert len(checkpoints) == 4
    assert min(log.glob("*.json")).stem == checkpoints[0].name.split(".")[0]
    assert len(pl.read_delta(table)) == 46
    # The stream looks for the newest version before it writes, also after a pause.
    paused.update_incremental()
    write_deltalake(
        paused, pl.DataFrame({"payment_id": ["next"], "event_date": ["2026-01-10"]}), mode="append"
    )
    assert len(pl.read_delta(table)) == 47


def test_a_missing_table_is_fine(tmp_path) -> None:
    assert lake.maintain(str(tmp_path / "none"), keep_days=2)["files"] == 0
