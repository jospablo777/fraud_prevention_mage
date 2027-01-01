"""Measures the monitoring on simulated banks and writes results/monitoring.json.

    make bench-monitor

Every bank lives through six calm weeks. Its next two weeks are then simulated many times, each
time with another change of `data_synthesizer.changes`. The blocks of the monitoring judge
them as the service does, but without MageML, Kafka and the scoring service. The result says
how soon each change was found, which wrong causes were named, and what was found although
nothing had changed.

The limits of the monitoring were chosen with the banks 1 to 4, so none of them is used here.

It needs Docker for a PostgreSQL, 10 GB of memory, 3 GB of disk and 20 minutes on 10 cores.
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import pickle
import shutil
import statistics
import subprocess
import sys
import time
import warnings
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from itertools import product
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pandas as pd
import psycopg
from deltalake import write_deltalake
from sklearn.metrics import average_precision_score

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from data_synthesizer.changes import Change  # noqa: E402
from data_synthesizer.payments import Payments  # noqa: E402
from data_synthesizer.reports import Reports  # noqa: E402
from data_synthesizer.rhythm import day_start  # noqa: E402
from data_synthesizer.simulation import LIVE_DAY, Simulation  # noqa: E402
from fraud_prevention_pipeline.blocks import run_pipeline  # noqa: E402
from fraud_prevention_pipeline.features import FEATURES, observe  # noqa: E402
from fraud_prevention_pipeline.scorecard import current  # noqa: E402

RESULTS = Path(__file__).with_name("results") / "monitoring.json"
EXAMPLE = ROOT / "model_watch/tests/example.json.gz"
SCHEMA = ROOT / "infra/postgres/schema.sql"

BANKS = range(11, 17)
CALM_BANKS = range(11, 23)
CALM_WEEKS = range(LIVE_DAY - 42, LIVE_DAY)
DAYS, CALM_DAYS = 14, 28
MORNING = 7 * 3_600_000  # ms. After six hours without a report the bank expects none.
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

SHARDS = 16
PROCESSES = min(10, os.cpu_count() or 1)
FITTING = min(4, PROCESSES)  # Each one needs up to 1.3 GB for a moment.
LIVE = pd.Timestamp(day_start(LIVE_DAY), unit="ms")
SERVER = {"host": "127.0.0.1", "user": "fraud", "password": "local-only"}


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
        list(pool.map(calm_weeks, *zip(*product(banks, range(SHARDS)), strict=True)))
        with ProcessPoolExecutor(FITTING, get_context("spawn"), quietly, (port, folder)) as few:
            list(few.map(set_reference, banks))
        for run in pool.map(judge, cases):
            runs.append(run)
            print(f"{len(runs):4d} of {len(cases)}  {run['name']}: {run['causes']}", flush=True)
        prepare(port, folder)
        for bank in banks:
            create(f"bank_{bank}", remove=True)
    return runs


# --- The bank ---


def calm_weeks(bank: int, shard: int) -> None:
    """The calm weeks of every sixteenth card, and what the stream remembers after them."""
    profiles: dict[str, Any] = {}
    parts = [
        scored(payments[payments.card % SHARDS == shard], simulation, profiles)
        for simulation in [Case(bank).simulation]
        for payments in map(simulation.payments, CALM_WEEKS)
    ]
    folder = place(bank)
    folder.mkdir(parents=True, exist_ok=True)
    pd.concat(parts).to_parquet(folder / f"payments-{shard}.parquet")
    (folder / f"profiles-{shard}.pickle").write_bytes(pickle.dumps(profiles))


def scored(payments: Payments, simulation: Simulation, profiles: dict[str, Any]) -> pd.DataFrame:
    """Payments as the stream writes them to the lake, and which of them are `stolen`."""
    kept = ("payment_id", "event_time", "card_id", "merchant_id", "device_id")
    rows = []
    for payment in payments.messages(simulation.world):
        card = payment["card_id"]
        features, profiles[card] = observe(profiles.get(card), payment)
        rows.append([*(payment[name] for name in kept), *features.values()])
    paid = pd.DataFrame(rows, columns=[*kept, *FEATURES])
    numbers = [name for name in FEATURES if name not in ("channel", "category")]
    paid = paid.astype(dict.fromkeys(numbers, "float64"))
    card = current()
    probability = card.probability(card.points({name: paid[name].to_numpy() for name in FEATURES}))
    return paid.assign(
        event_date=paid.event_time.str[:10],
        event_time=pd.to_datetime(payments.time_ms, unit="ms", utc=True).as_unit("us"),
        fraud_probability=probability.round(6),
        is_alert=probability * (paid.amount + card.fraud_fee) > card.review_cost,
        review_cost=card.review_cost,
        stolen=payments.is_fraud,
    )


def write_lake(folder: Path, paid: pd.DataFrame) -> None:
    write_deltalake(
        folder / "scored_payments",
        paid.drop(columns="stolen").reset_index(drop=True),
        partition_by=["event_date"],
        mode="append",
    )


def report(connection: psycopg.Connection, simulation: Simulation, days: range) -> None:
    """Stores the reports of some days, and those of the morning after."""
    told = Reports.concat([simulation.reports(day) for day in range(days.start, days.stop + 1)])
    told = told[told.time_ms < day_start(days.stop) + MORNING]
    columns = "payment_id, card_id, amount, reported_at"
    with connection.cursor().copy(f"COPY fraud_reports ({columns}) FROM STDIN") as copy:
        for message in told.messages():
            copy.write_row(tuple(message.values()))


def morning(simulation: Simulation, day: int) -> Payments:
    """The first hours of a day. The verdict on the day before waits for them."""
    payments = simulation.payments(day)
    return payments[payments.time_ms < day_start(day) + MORNING]


# --- The monitoring ---


def set_reference(bank: int) -> None:
    """The first run of the service: it takes the test days as reference and judges them.

    The cases bring their own payments and reports of the morning after.
    """
    simulation, folder = Case(bank).simulation, place(bank)
    paid = pd.concat(map(pd.read_parquet, sorted(folder.glob("payments-*.parquet"))))
    write_lake(folder / "lake", paid.sort_values("event_time"))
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
    """Runs the pipelines on every day of a case and reads what they stored."""
    paid = continue_bank(case)
    judge_all_days()
    run_pipeline("watch_hours")
    with connect(case.name) as connection:
        first = CALM_WEEKS.start if case.change is None else LIVE_DAY
        found = connection.execute(
            "SELECT day - %s, findings FROM monitoring.days WHERE day >= %s ORDER BY day",
            [LIVE.date(), pd.Timestamp(day_start(first), unit="ms").date()],
        ).fetchall()
        shifts = connection.execute(
            "SELECT signal, extract(epoch FROM found_at - %s) / 3600"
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
        "hours": [[signal, round(float(hours), 1)] for signal, hours in shifts],
        "seen": middle([seen(one) for _, one in measures.groupby("day")]),
        "model": quality(paid, len(case.days)),
    }


def continue_bank(case: Case) -> pd.DataFrame:
    """The days of a case, added to a copy of its bank. The blocks then find that copy."""
    folder, simulation = place(case.bank), case.simulation
    profiles: dict[str, Any] = {}
    for file in folder.glob("profiles-*.pickle"):
        profiles |= pickle.loads(file.read_bytes())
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
        "days_per_case": DAYS,
        "changes": [
            {"kind": kind, "shape": shape, "strength": strength, **outcome(kind, group)}
            for (kind, shape, strength), group in groups.items()
        ],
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
            list(pool.map(calm_weeks, [case.bank] * SHARDS, range(SHARDS)))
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
    recent = {f"{LIVE.date()}"}
    for name in ("reference", "days", "measures", "hours", "shifts", "notices"):
        rows = connection.execute(
            f"SELECT to_jsonb(one) FROM monitoring.{name} AS one ORDER BY 1"
        ).fetchall()
        content = [row for (row,) in rows]
        if name == "days":
            recent = {row["day"] for row in sorted(content, key=lambda row: row["day"])[-details:]}
        for row in content:
            for key, value in row.items():
                if isinstance(value, float):
                    row[key] = float(f"{value:.6g}")
            if name == "measures" and row["day"] not in recent:
                row["detail"] = None
        yield name, content


# --- PostgreSQL, folders and settings ---

_place: dict[str, Any] = {}


def quietly(port: int, folder: str) -> None:
    """Prepares a process of a pool. The blocks print what they did, and nobody reads it."""
    sys.stdout = Path(os.devnull).open("w")  # noqa: SIM115
    prepare(port, folder)


def prepare(port: int, folder: str) -> None:
    """Settings of a process. NannyML warns about the few chunks of a short period."""
    warnings.simplefilter("ignore")
    _place.update(port=port, folder=Path(folder))
    os.environ.update(
        POSTGRES_HOST=SERVER["host"],
        POSTGRES_PORT=str(port),
        POSTGRES_USER=SERVER["user"],
        POSTGRES_PASSWORD=SERVER["password"],
        NML_DISABLE_USAGE_LOGGING="1",
        DO_NOT_TRACK="1",
    )


def place(bank: int) -> Path:
    return _place["folder"] / f"bank-{bank}"


def settle(database: str, lake: Path, monitoring: Path) -> None:
    """Tells the blocks where this bank is."""
    monitoring.mkdir(exist_ok=True)
    os.environ.update(POSTGRES_DB=database, LAKE_ROOT=str(lake), MONITORING_ROOT=str(monitoring))


@contextmanager
def postgres() -> Iterator[int]:
    """The port of a PostgreSQL: the one in TEST_POSTGRES_PORT, or one for this run."""
    if port := os.environ.get("TEST_POSTGRES_PORT"):
        yield int(port)
        return
    name = "fraud-monitor-postgres"
    docker(
        *("run", "--detach", "--rm", "--name", name, "--publish", "127.0.0.1::5432"),
        *("--env", "POSTGRES_USER=fraud", "--env", "POSTGRES_PASSWORD=local-only"),
        "postgres:19.0-alpine",
    )
    try:
        port = int(docker("port", name, "5432").rsplit(":", 1)[1])
        for _ in range(60):
            try:
                psycopg.connect(dbname="postgres", port=port, **SERVER).close()
                break
            except psycopg.OperationalError:
                time.sleep(1)
        yield port
    finally:
        docker("stop", name)


def docker(*arguments: str) -> str:
    done = subprocess.run(["docker", *arguments], check=True, capture_output=True, text=True)
    return done.stdout.strip()


def connect(database: str) -> psycopg.Connection:
    return psycopg.connect(dbname=database, port=_place["port"], **SERVER)


def create(database: str, template: str = "template1", *, remove: bool = False) -> None:
    with psycopg.connect(
        dbname="postgres", port=_place["port"], autocommit=True, **SERVER
    ) as connection:
        connection.execute(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')
        if not remove:
            connection.execute(f'CREATE DATABASE "{database}" TEMPLATE "{template}"')


if __name__ == "__main__":
    main()
