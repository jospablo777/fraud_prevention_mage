"""Simulated banks for the experiments: their payments, scores, alerts, reports and stores.

Everything comes from the code of the services, without Kafka, MageML and containers. A process
calls `prepare` once, and `settle` before its blocks work on another bank.
"""

from __future__ import annotations

import os
import pickle
import subprocess
import sys
import time
import warnings
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg
from deltalake import write_deltalake
from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from data_synthesizer.payments import Payments  # noqa: E402
from data_synthesizer.reports import Reports  # noqa: E402
from data_synthesizer.rhythm import day_start  # noqa: E402
from data_synthesizer.simulation import LIVE_DAY, Simulation  # noqa: E402
from fraud_prevention_pipeline.blocks import load  # noqa: E402
from fraud_prevention_pipeline.features import FEATURES, observe  # noqa: E402
from fraud_prevention_pipeline.scorecard import current  # noqa: E402

SCHEMA = ROOT / "infra/postgres/schema.sql"
SERVER = {"host": "127.0.0.1", "user": "fraud", "password": "local-only"}

CALM_WEEKS = range(LIVE_DAY - 42, LIVE_DAY)
LIVE = pd.Timestamp(day_start(LIVE_DAY), unit="ms")
MORNING = 7 * 3_600_000  # ms. After six hours without a report the bank expects none.

SHARDS = 16
PROCESSES = min(10, os.cpu_count() or 1)
TRUTH = ["stolen", "scheme"]  # what only the simulation knows

COPIED = ("payment_id", "event_time", "card_id", "merchant_id", "device_id", "city", "country")
ALERT = (
    *("alert_id", "detector", "payment_id", "event_time", "card_id", "amount", "merchant_id"),
    *("category", "channel", "device_id", "city", "country", "fraud_probability"),
    *("expected_loss", "reasons", "evidence", "model_version"),
)


# --- Payments ---


def shard_of_days(bank: int, shard: int, days: range = CALM_WEEKS) -> None:
    """The days of every sixteenth card, and what the stream remembers after them."""
    simulation, profiles = Simulation(seed=bank), {}
    parts = [
        scored(payments[payments.card % SHARDS == shard], simulation, profiles)
        for payments in map(simulation.payments, days)
    ]
    folder = place(bank)
    folder.mkdir(parents=True, exist_ok=True)
    pd.concat(parts).to_parquet(folder / f"payments-{shard}.parquet")
    (folder / f"profiles-{shard}.pickle").write_bytes(pickle.dumps(profiles))


def read_days(bank: int) -> pd.DataFrame:
    """What `shard_of_days` stored, in the order of the payments."""
    parts = [pd.read_parquet(one) for one in sorted(place(bank).glob("payments-*.parquet"))]
    return pd.concat(parts).sort_values("event_time", ignore_index=True)


def read_profiles(bank: int) -> dict[str, Any]:
    profiles: dict[str, Any] = {}
    for file in place(bank).glob("profiles-*.pickle"):
        profiles |= pickle.loads(file.read_bytes())
    return profiles


def scored(payments: Payments, simulation: Simulation, profiles: dict[str, Any]) -> pd.DataFrame:
    """Payments as the stream writes them to the lake, and the truth about each of them."""
    rows = []
    for payment in payments.messages(simulation.world):
        card = payment["card_id"]
        features, profiles[card] = observe(profiles.get(card), payment)
        rows.append([*(payment[name] for name in COPIED), *features.values()])
    paid = pd.DataFrame(rows, columns=[*COPIED, *FEATURES])
    numbers = [name for name in FEATURES if name not in ("channel", "category")]
    paid = paid.astype(dict.fromkeys(numbers, "float64"))
    card = current()
    probability = card.probability(card.points({name: paid[name].to_numpy() for name in FEATURES}))
    probability = probability.round(6)
    loss = (probability * (paid.amount + card.fraud_fee)).round(4)
    return paid.assign(
        event_date=paid.event_time.str[:10],
        event_time=pd.to_datetime(payments.time_ms, unit="ms", utc=True).as_unit("us"),
        fraud_probability=probability,
        expected_loss=loss,
        is_alert=loss > card.review_cost,
        review_cost=card.review_cost,
        model_version=card.version,
        stolen=payments.is_fraud,
        scheme=payments.scheme,
    )


def morning(simulation: Simulation, day: int) -> Payments:
    """The first hours of a day. Whoever judges the day before waits for them."""
    payments = simulation.payments(day)
    return payments[payments.time_ms < day_start(day) + MORNING]


def write_lake(folder: Path, paid: pd.DataFrame) -> None:
    write_deltalake(
        folder / "scored_payments",
        paid.drop(columns=TRUTH).reset_index(drop=True),
        partition_by=["event_date"],
        mode="append",
    )


# --- Alerts and reports ---


def raise_alerts(connection: psycopg.Connection, paid: pd.DataFrame) -> None:
    """Stores the alerts of both detectors, which are blocks of the streams."""
    flagged = [{"data": one} for one in _messages(paid[paid.is_alert])]
    found = load("model_alerts", "transformer")[0](flagged)
    card_testing = load("card_testing", "transformer")[0]
    # Only a device with several cards can be a bot, and the block looks at one payment at a time.
    cards = paid.groupby("device_id").card_id.nunique()
    devices = cards.index[cards >= card_testing.__globals__["CARDS"]]
    shared = _messages(paid[paid.device_id.isin(devices)])
    found += card_testing(shared, state={}, timers={}, fired={}, watermark=0)
    with connection.cursor().copy(f"COPY alerts ({', '.join(ALERT)}) FROM STDIN") as copy:
        for alert in found:
            row = alert["data"] | {"evidence": Jsonb(alert["data"]["evidence"])}
            copy.write_row([row[name] for name in ALERT])


def _messages(paid: pd.DataFrame) -> list[dict[str, Any]]:
    times = paid.event_time.dt.strftime("%Y-%m-%dT%H:%M:%S.%f").str[:-3] + "Z"
    return paid.assign(event_time=times).astype(object).where(paid.notna(), None).to_dict("records")


def report(connection: psycopg.Connection, simulation: Simulation, days: range) -> None:
    """Stores the reports of some days, and those of the morning after."""
    told = Reports.concat([simulation.reports(day) for day in range(days.start, days.stop + 1)])
    told = told[told.time_ms < day_start(days.stop) + MORNING]
    columns = "payment_id, card_id, amount, reported_at"
    with connection.cursor().copy(f"COPY fraud_reports ({columns}) FROM STDIN") as copy:
        for message in told.messages():
            copy.write_row(tuple(message.values()))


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


def settle(database: str, lake: Path, monitoring: Path | None = None) -> None:
    """Tells the blocks where this bank is."""
    os.environ.update(POSTGRES_DB=database, LAKE_ROOT=str(lake))
    if monitoring:
        monitoring.mkdir(exist_ok=True)
        os.environ.update(MONITORING_ROOT=str(monitoring))


@contextmanager
def postgres() -> Iterator[int]:
    """The port of a PostgreSQL: the one in TEST_POSTGRES_PORT, or one for this run."""
    if port := os.environ.get("TEST_POSTGRES_PORT"):
        yield int(port)
        return
    name = "fraud-experiment-postgres"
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


def rows(connection: psycopg.Connection, query: str, values: Sequence[Any] = ()) -> list[dict]:
    """Rows as JSON, with six digits per number, for an example that a test can load."""
    text = f"SELECT to_jsonb(one) FROM ({query}) AS one ORDER BY 1"
    found = connection.execute(text, values).fetchall()
    return [
        {key: float(f"{value:.6g}") if isinstance(value, float) else value for key, value in items}
        for items in (row.items() for (row,) in found)
    ]
