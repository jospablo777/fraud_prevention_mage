"""Housekeeping of the Delta table that keeps every scored payment."""

from __future__ import annotations

import time
from collections import Counter
from pathlib import Path

from deltalake import DeltaTable

# Readers of an older version of the table have this long to finish.
READER_HOURS = 1
# A date with fewer payments comes from a terminal with a wrong clock.
FEWEST_IN_A_DAY = 10


def maintain(table_path: str, keep_days: int) -> dict[str, int]:
    """Drop the oldest days, merge small files and delete the ones nobody uses.

    The stream commits every five seconds, so without this the table grows by 17,000 files a
    day, and its log by 20 GB a month. `keep_days` counts the days that hold payments, newest
    first. The payments carry simulated time, so the calendar on the wall says nothing about
    their age.
    """
    if not (Path(table_path) / "_delta_log").exists():
        return {"days": 0, "files": 0, "rows_expired": 0, "files_merged": 0, "files_deleted": 0}
    table = DeltaTable(table_path)
    days = _days(table)
    rows_expired = 0
    if len(days) > keep_days:
        removed = table.delete(f"event_date < '{days[-keep_days]}'")
        rows_expired = removed["num_deleted_rows"] or 0
    # Six days at once, on six processors, would take 300 MB more and save 0.3 s.
    merged = table.optimize.compact(max_concurrent_tasks=1)
    deleted = table.vacuum(
        retention_hours=READER_HOURS, enforce_retention_duration=False, dry_run=False
    )
    table.create_checkpoint()
    _shorten(Path(table_path) / "_delta_log")
    return {
        "days": min(len(days), keep_days),
        "files": len(table.file_uris()),
        "rows_expired": rows_expired,
        "files_merged": merged["numFilesRemoved"],
        "files_deleted": len(deleted),
    }


def _days(table: DeltaTable) -> list[str]:
    """The dates of the table, the oldest first."""
    files = table.get_add_actions(flatten=True)
    payments: Counter[str] = Counter()
    dates, counts = (files[name].to_pylist() for name in ("partition.event_date", "num_records"))
    for date, count in zip(dates, counts, strict=True):
        payments[date] += count
    return sorted(date for date, count in payments.items() if count >= FEWEST_IN_A_DAY)


def _shorten(log: Path) -> None:
    """Deletes what came before the newest checkpoint that is older than any reader.

    Without a setting of the table, Delta keeps its log for 30 days, and each checkpoint names
    all files that were deleted in the last week. The steps are those of the protocol,
    https://github.com/delta-io/delta/blob/master/PROTOCOL.md#metadata-cleanup
    """
    limit = time.time() - READER_HOURS * 3600
    old = [one for one in log.glob("*.checkpoint.parquet") if one.stat().st_mtime < limit]
    first = max(map(_version, old), default=0)
    for file in log.glob("[0-9]*"):
        if _version(file) < first:
            file.unlink()


def _version(file: Path) -> int:
    return int(file.name.split(".")[0])
