"""Measures the monitoring on simulated banks and writes results/monitoring.json.

    make bench-monitor

Every bank lives through six calm weeks. Its next two weeks are then simulated many times, each
time with another change of `data_synthesizer.changes`. The blocks of the monitoring judge
them as the service does, but without MageML, Kafka and the scoring service. The result says
how soon each change was found, which wrong causes were named, and what was found although
nothing had changed. The hours of the calm weeks also get faults that end again, which shows how
soon the hourly watch notices an end.

The limits of the monitoring were chosen with the banks 1 to 4, so none of them is used here.

It needs Docker for a PostgreSQL, 10 GB of memory, 3 GB of disk and 20 minutes on 10 cores.
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import shutil
import statistics
import time
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from itertools import product
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import numpy as np
import pandas as pd
import psycopg
from bank import (
    CALM_WEEKS,
    LIVE,
    PROCESSES,
    ROOT,
    SCHEMA,
    SHARDS,
    connect,
    create,
    morning,
    place,
    postgres,
    prepare,
    quietly,
    read_days,
    read_profiles,
    report,
    rows,
    scored,
    settle,
    shard_of_days,
    write_lake,
)
from sklearn.metrics import average_precision_score

from data_synthesizer.changes import Change
from data_synthesizer.simulation import LIVE_DAY, Simulation
from fraud_prevention_pipeline.blocks import block, run_pipeline

RESULTS = Path(__file__).with_name("results") / "monitoring.json"
EXAMPLE = ROOT / "model_watch/tests/example.json.gz"
HOUR = pd.Timedelta(hours=1)

BANKS = range(11, 17)
CALM_BANKS = range(11, 23)
DAYS, CALM_DAYS = 14, 28
VARIANTS = (("sudden", 1.0), ("sudden", 0.5), ("sudden", 0.25), ("gradual", 1.0))

# The causes that the monitoring should name.
CAUSES = {
    "online_shopping": {"inputs_moved"},
    "price_rise": {"inputs_moved"},
    "travel_season": {"inputs_moved"},
    "new_customers": {"inputs_moved"},
    "careful_fraudsters": {"fraud_changed"},
    "remote_access": {"fraud_changed"},
    "game_credits": {"more_alerts"},
    "fraud_wave": {"fraud_wave"},
    "missing_devices": {"silent_shops"},
    "amounts_in_cents": {"shops_in_cents"},
    "slow_reports": {"reports_missing"},
    "lost_reports": {"reports_missing"},
}

# What a fault does to the signals of the hourly watch: a small one, hardly worth a message, and
# a large one. Payments, amounts and alerts get a factor, the others an addition.
FAULTS = {
    "payments": (0.85, 0.6),
    "amount": (1.15, 0.7),
    "alerts": (1.8, 4),
    "online": (0.045, -0.12),
    "without_device": (0.045, 0.5),
    "score": (0.3, 0.8),
}
FAULT_HOURS = (4, 24, 240)
FAULT_BEGINS = range(12, 276, 33)  # Hours after the reference, each at another hour of the day.

FITTING = min(4, PROCESSES)  # Each one needs up to 1.3 GB for a moment.


@dataclass(frozen=True)
class Case:
    """Two weeks of a bank with a change, or four without one."""

    bank: int
    change: Change | None = None

    @property
    def name(self) -> str:
        if self.change is None:
            return f"bank_{self.bank}_calm"
        return f"bank_{self.bank}_{self.change.kind}_{self.change.shape}_{self.change.strength:g}"

    @property
    def simulation(self) -> Simulation:
        return Simulation(seed=self.bank, changes=[self.change] if self.change else [])

    @property
    def days(self) -> range:
        return range(LIVE_DAY, LIVE_DAY + (DAYS if self.change else CALM_DAYS))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--banks", type=int, nargs="+", default=list(BANKS))
    parser.add_argument("--calm-banks", type=int, nargs="+", default=list(CALM_BANKS))
    parser.add_argument("--kinds", nargs="+", default=list(CAUSES), choices=list(CAUSES))
    parser.add_argument("--out", type=Path, default=RESULTS)
    parser.add_argument("--example", action="store_true", help="only make the example of the tests")
    asked = parser.parse_args()
    if asked.example:
        write_example()
        return
    changes = [
        Change(kind, LIVE_DAY, strength, shape, DAYS)
        for kind, (shape, strength) in product(asked.kinds, VARIANTS)
    ]
    cases = [Case(bank) for bank in asked.calm_banks]
    cases += [Case(bank, change) for bank in asked.banks for change in changes]
    began = time.perf_counter()
    runs = judged(cases)
    asked.out.write_text(json.dumps(summary(runs), indent=1) + "\n")
    print(f"wrote {asked.out} after {(time.perf_counter() - began) / 60:.0f} minutes")


def judged(cases: list[Case]) -> list[dict[str, Any]]:
    """What the monitoring said about each case."""
    banks = sorted({case.bank for case in cases})
    runs = []
    with (
        postgres() as port,
        TemporaryDirectory(ignore_cleanup_errors=True) as folder,
        ProcessPoolExecutor(PROCESSES, get_context("spawn"), quietly, (port, folder)) as pool,
    ):
        list(pool.map(shard_of_days, *zip(*product(banks, range(SHARDS)), strict=True)))
        with ProcessPoolExecutor(FITTING, get_context("spawn"), quietly, (port, folder)) as few:
            list(few.map(set_reference, banks))
        for run in pool.map(judge, cases):
            runs.append(run)
            print(f"{len(runs):4d} of {len(cases)}  {run['name']}: {run['causes']}", flush=True)
        prepare(port, folder)
        for bank in banks:
            create(f"bank_{bank}", remove=True)
    return runs


# --- The monitoring ---


def set_reference(bank: int) -> None:
    """The first run of the service: it takes the test days as reference and judges them.

    The cases bring their own payments and reports of the morning after.
    """
    simulation, folder = Case(bank).simulation, place(bank)
    write_lake(folder / "lake", read_days(bank))
    shutil.copytree(folder / "lake", folder / "first_lake", copy_function=os.link)
    write_lake(folder / "first_lake", scored(morning(simulation, LIVE_DAY), simulation, {}))
    create(f"bank_{bank}")
    with connect(f"bank_{bank}") as connection:
        connection.execute(SCHEMA.read_text())
        report(connection, simulation, CALM_WEEKS)
    settle(f"bank_{bank}", folder / "first_lake", folder / "monitoring")
    if "save_reference" not in run_pipeline("set_reference"):
        raise RuntimeError(f"bank {bank} has no reference")
    judge_all_days()
    with connect(f"bank_{bank}") as connection:
        connection.execute("DELETE FROM fraud_reports WHERE reported_at >= %s", [f"{LIVE}Z"])


def judge(case: Case) -> dict[str, Any]:
    """Runs the pipelines on every day of a case and reads what they stored.

    A change within a day counts from the end of the hour in which it was found.
    """
    paid = continue_bank(case)
    judge_all_days()
    hours = run_pipeline("watch_hours")["hours_so_far"]
    with connect(case.name) as connection:
        found = connection.execute(
            "SELECT day - %(live)s::date, findings FROM monitoring.days"
            " WHERE day >= %(live)s::date ORDER BY day",
            {"live": LIVE.date()},
        ).fetchall()
        shifts = connection.execute(
            "SELECT signal, extract(epoch FROM found_at - %s) / 3600 + 1, is_back"
            " FROM monitoring.shifts ORDER BY found_at",
            [f"{LIVE}Z"],
        ).fetchall()
        measures = pd.DataFrame(
            connection.execute(
                "SELECT day, monitor, subject, value, usual, low, high FROM monitoring.measures"
                " WHERE day >= %s",
                [LIVE.date()],
            ).fetchall(),
            columns=["day", "monitor", "subject", "value", "usual", "low", "high"],
        ).set_index(["monitor", "subject"])
    create(case.name, remove=True)
    shutil.rmtree(place(case.bank) / case.name)
    causes: dict[str, list[int]] = {}
    for day, findings in found:
        for one in findings:
            causes.setdefault(one["cause"], []).append(day + 1)
    return {
        "name": case.name,
        "bank": case.bank,
        "kind": case.change and case.change.kind,
        "shape": case.change and case.change.shape,
        "strength": case.change and case.change.strength,
        "days": len(found),
        "causes": causes,
        "hours": [[name, round(float(hours), 1)] for name, hours, is_back in shifts if not is_back],
        "faults": [] if case.change else list(ends_of_faults(hours, case.bank)),
        "fault": None if case.change else one_fault(hours),
        "seen": middle([seen(one) for _, one in measures.groupby("day")]),
        "model": quality(paid, len(case.days)),
    }


def ends_of_faults(hours: pd.DataFrame, bank: int) -> Iterator[dict[str, Any]]:
    """What the hourly watch says about faults that end again, in the hours of a calm bank."""
    find_shifts, chance = block("find_shifts"), np.random.default_rng(bank)
    for lasts, size, begin in product(FAULT_HOURS, (0, 1), FAULT_BEGINS):
        begins, ends = LIVE + begin * HOUR, LIVE + (begin + lasts) * HOUR
        during = hours.hour.between(begins, ends, inclusive="left")
        broken = hours.copy()
        for signal, sizes in FAULTS.items():
            broken.loc[during, signal] = faulty(signal, hours[signal][during], sizes[size], chance)
        shifts = find_shifts(broken)
        for signal in FAULTS:
            seen = shifts[shifts.signal == signal]
            back = seen.found_at[seen.is_back]
            after = back[back >= ends]
            yield {
                "lasts": lasts,
                "is_noticed": not seen.empty,
                "is_called_over": bool((back < ends).any()),
                "over_after": None if after.empty else (after.iloc[0] - ends) / HOUR + 1,
            }


def one_fault(hours: pd.DataFrame) -> dict[str, Any]:
    """A day with 40% fewer payments hour by hour, with what the hourly watch makes of it.

    `evidence` has the sums of Page's test for the usual level. It starts when the fault is known.
    """
    begins, ends = LIVE + 6 * HOUR, LIVE + 30 * HOUR
    during = hours.hour.between(begins, ends, inclusive="left")
    broken = hours.assign(
        payments=hours.payments.where(~during, hours.payments * FAULTS["payments"][1])
    )
    find_shifts = block("find_shifts")
    signal = find_shifts.__globals__["_Signal"]("payments", broken)
    shifts = find_shifts(broken)
    shifts = shifts[shifts.signal == "payments"]
    place = {hour: number for number, hour in enumerate(broken.hour)}
    first, found = (place[shifts[name].iloc[0]] for name in ("started_at", "found_at"))
    test = find_shifts.__globals__["_WayBack"](signal, first, found + 1)
    evidence = {found: test.sum}
    for hour in range(found + 1, place[shifts.found_at.iloc[1]] + 1):
        test.update(hour)
        evidence[hour] = test.sum
    shown = range(place[begins] - 24, place[ends] + 25)
    return {
        "begins": f"{begins}",
        "ends": f"{ends}",
        "messages": [
            {
                "after": f"{one.found_at + HOUR}",
                "since": f"{one.started_at}",
                "is_back": one.is_back,
            }
            for one in shifts.itertuples()
        ],
        "first_hour": f"{broken.hour[shown.start]}",
        "payments": [round(broken.payments[hour]) for hour in shown],
        "usual": [round(signal.usual[hour]) for hour in shown],
        "evidence": [
            round(float(evidence[hour]), 1) if hour in evidence else None for hour in shown
        ],
    }


def faulty(signal: str, calm: pd.Series, size: float, chance: np.random.Generator) -> pd.Series:
    if signal == "alerts":  # They come one by one, so their number varies by its square root.
        return calm + chance.poisson((size - 1) * calm.mean(), len(calm))
    return calm * size if signal in ("payments", "amount") else calm + size


def continue_bank(case: Case) -> pd.DataFrame:
    """The days of a case, added to a copy of its bank. The blocks then find that copy."""
    folder, simulation = place(case.bank), case.simulation
    profiles = read_profiles(case.bank)
    lake = folder / case.name / "lake"
    shutil.copytree(folder / "lake", lake, copy_function=os.link)
    paid = pd.concat(scored(simulation.payments(day), simulation, profiles) for day in case.days)
    write_lake(lake, paid)
    write_lake(lake, scored(morning(simulation, case.days.stop), simulation, profiles))
    create(case.name, template=f"bank_{case.bank}")
    with connect(case.name) as connection:
        report(connection, simulation, case.days)
    settle(case.name, lake, folder / "monitoring")
    return paid


def judge_all_days() -> None:
    while "save_verdicts" in run_pipeline("judge_days", days_per_run=5):
        pass


def seen(measures: pd.DataFrame) -> dict[str, float | None]:
    """The numbers of a day that tell the causes apart."""
    beyond = (measures.value > measures.high) | (measures.value < measures.low)
    numbers = {
        "failed_checks": beyond.loc["data"].sum(),
        "inputs_moved": beyond.loc["inputs"].sum(),
        "largest_shift": measures.value["inputs"].max(),
        "alerts": measures.value["score", "alerts"] / measures.usual["score", "alerts"],
        "estimated_recall": measures.value["estimate", "recall"],
        "cards_reported": measures.value["reports", "total"],
        "share_with_alert": measures.value["reports", "share"],
    }
    return {name: None if pd.isna(one) else round(float(one), 3) for name, one in numbers.items()}


def quality(paid: pd.DataFrame, days: int) -> dict[str, float]:
    """What the scorecard achieved, measured with the truth that no bank has."""
    caught, missed = (paid.stolen & paid.is_alert).sum(), paid.stolen & ~paid.is_alert
    return {
        "average_precision": round(
            float(average_precision_score(paid.stolen, paid.fraud_probability)), 3
        ),
        "recall": round(float(caught / paid.stolen.sum()), 3),
        "precision": round(float(caught / paid.is_alert.sum()), 3),
        "alerts_per_day": round(float(paid.is_alert.sum() / days), 1),
        "missed_euros_per_day": round(float(paid.amount[missed].sum() / days)),
    }


# --- The summary ---


def summary(runs: list[dict[str, Any]]) -> dict[str, Any]:
    calm = [run for run in runs if run["kind"] is None]
    false_alarms = [
        {"bank": run["bank"], "day": day, "cause": cause}
        for run in calm
        for cause, days in run["causes"].items()
        for day in days
    ]
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for run in runs:
        if run["kind"]:
            groups.setdefault((run["kind"], run["shape"], run["strength"]), []).append(run)
    return {
        "calm": {
            "banks": [run["bank"] for run in calm],
            "days": sum(run["days"] for run in calm),
            "findings": false_alarms,
            "hourly_messages": sum(len(run["hours"]) for run in calm),
            "seen": middle([run["seen"] for run in calm]),
            "model": middle([run["model"] for run in calm]),
        },
        "faults": [
            ends_noticed(lasts, [one for run in calm for one in run["faults"]])
            for lasts in FAULT_HOURS
        ],
        "fault": calm[0]["fault"],
        "days_per_case": DAYS,
        "changes": [
            {"kind": kind, "shape": shape, "strength": strength, **outcome(kind, group)}
            for (kind, shape, strength), group in groups.items()
        ],
    }


def ends_noticed(lasts: int, faults: list[dict[str, Any]]) -> dict[str, Any]:
    """`hours_until_over` is the median of the hours between an end and its message."""
    faults = [one for one in faults if one["lasts"] == lasts]
    noticed = [one for one in faults if one["is_noticed"]]
    after = [one["over_after"] for one in noticed if one["over_after"] is not None]
    return {
        "hours": lasts,
        "faults": len(faults),
        "noticed": len(noticed),
        "called_over_too_early": sum(one["is_called_over"] for one in noticed),
        "ends_noticed": len(after),
        "hours_until_over": statistics.median(after) if after else None,
        "longest": max(after, default=None),
    }


def outcome(kind: str, runs: list[dict[str, Any]]) -> dict[str, Any]:
    """`days` has the day of the first right verdict in each bank, `hours` the first message."""
    wrong: Counter[str] = Counter()
    days, hours = [], []
    for run in runs:
        right = [day for cause in CAUSES[kind] for day in run["causes"].get(cause, [])]
        days.append(min(right, default=None))
        hours.append(min((after for _, after in run["hours"]), default=None))
        for cause, others in run["causes"].items():
            if cause not in CAUSES[kind]:
                wrong[cause] += len(others)
    return {
        "banks": [run["bank"] for run in runs],
        "days": days,
        "hours": hours,
        "other_causes": dict(wrong),
        "seen": middle([run["seen"] for run in runs]),
        "model": middle([run["model"] for run in runs]),
    }


def middle(rows: list[dict[str, float | None]]) -> dict[str, float | None]:
    """The median of each number."""
    known = {name: [row[name] for row in rows if row[name] is not None] for name in rows[0]}
    return {
        name: round(statistics.median(values), 3) if values else None
        for name, values in known.items()
    }


# --- The example of the web app's tests ---


def write_example(days: int = 20, details: int = 2) -> None:
    """The results of the monitoring on a bank whose fraudsters learn, as the pages read them.

    Only the last days keep their details, because those are most of the size.
    """
    case = Case(1, Change("careful_fraudsters", LIVE_DAY))
    with postgres() as port, TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        prepare(port, folder)
        with ProcessPoolExecutor(PROCESSES, get_context("spawn"), quietly, (port, folder)) as pool:
            list(pool.map(shard_of_days, [case.bank] * SHARDS, range(SHARDS)))
        set_reference(case.bank)
        continue_bank(Longer(case.bank, case.change, days))
        judge_all_days()
        run_pipeline("watch_hours")
        with connect(case.name) as connection:
            content = dict(tables(connection, details))
        create(case.name, remove=True)
    text = json.dumps(content, separators=(",", ":"), ensure_ascii=False)
    EXAMPLE.write_bytes(gzip.compress(text.encode(), mtime=0))
    print(f"wrote {EXAMPLE}, {EXAMPLE.stat().st_size:,} bytes")


@dataclass(frozen=True)
class Longer(Case):
    length: int = DAYS

    @property
    def days(self) -> range:
        return range(LIVE_DAY, LIVE_DAY + self.length)


def tables(connection: psycopg.Connection, details: int) -> Iterator[tuple[str, list[dict]]]:
    """The results by their table. All get the same time, so a second run writes the same file."""
    made = dict.fromkeys(("set_at", "judged_at", "created_at", "delivered_at"), f"{LIVE}+00:00")
    recent = {f"{LIVE.date()}"}
    for name in ("reference", "days", "measures", "hours", "shifts", "notices"):
        content = rows(connection, f"SELECT * FROM monitoring.{name}")
        if name == "days":
            recent = {row["day"] for row in sorted(content, key=lambda row: row["day"])[-details:]}
        for row in content:
            row |= {column: time for column, time in made.items() if row.get(column)}
            if name == "measures" and row["day"] not in recent:
                row["detail"] = None
        yield name, content


if __name__ == "__main__":
    main()
