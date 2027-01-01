from __future__ import annotations

import json
import os
from collections.abc import Callable
from itertools import count
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
import psycopg
import pytest
from deltalake import write_deltalake
from jsonschema import Draft202012Validator

from fraud_prevention_pipeline.features import CATEGORIES, FEATURES
from fraud_prevention_pipeline.scorecard import current

PROJECT = Path(__file__).resolve().parents[1]
PUBLISHED_MS = 1_798_279_200_123  # 2026-12-26T10:00:00.123Z


@pytest.fixture(scope="session")
def contract():
    def validator(name: str) -> Draft202012Validator:
        path = PROJECT.parent / "contracts" / f"{name}.schema.json"
        return Draft202012Validator(json.loads(path.read_text()))

    return validator


@pytest.fixture
def payment() -> Callable[..., dict[str, Any]]:
    """A valid payment. Keyword arguments replace its fields."""
    number = count()

    def make(**fields: Any) -> dict[str, Any]:
        return {
            "payment_id": f"{next(number):016x}",
            "event_time": "2026-03-02T12:00:00.000Z",
            "card_id": "card-00001",
            "amount": 21.5,
            "merchant_id": "shop-0001",
            "category": "groceries",
            "channel": "contactless",
            "device_id": None,
            "city": "Ghent",
            "country": "BE",
            "latitude": 51.05,
            "longitude": 3.72,
        } | fields

    return make


@pytest.fixture
def message() -> Callable[..., dict[str, Any]]:
    """A payment as the Kafka source hands it over."""
    offset = count()

    def make(data: Any, key: str | None = "card-00001") -> dict[str, Any]:
        metadata = {"key": key, "partition": 0, "offset": next(offset), "time": PUBLISHED_MS}
        return {"data": data, "metadata": metadata | {"topic": "payments"}}

    return make


# --- A small bank for the pipelines that read the lake and the database ---

PORT = os.environ.get("TEST_POSTGRES_PORT")
SERVER = {"host": "127.0.0.1", "port": PORT, "user": "fraud", "password": "local-only"}
SCHEMA = PROJECT.parent / "infra/postgres/schema.sql"
PER_DAY, SHOPS, ONLINE_SHOPS = 4_000, 40, 10

type Change = Callable[[pd.DataFrame], pd.DataFrame]


def payments_of(day: pd.Timestamp, thefts: int, quiet: float) -> pd.DataFrame:
    """A day of ordinary payments and some thefts, of which the `quiet` ones look ordinary."""
    chance = np.random.default_rng([7, day.dayofyear])
    number = PER_DAY + thefts
    stolen = np.arange(number) >= PER_DAY
    loud = stolen & (np.arange(number) >= PER_DAY + round(quiet * thefts))
    online = (chance.random(number) < 0.25) | stolen
    shop = np.where(online, chance.integers(ONLINE_SHOPS, size=number), 0)
    shop = np.where(online, shop, chance.integers(ONLINE_SHOPS, SHOPS, size=number))
    amount = np.where(loud, chance.uniform(300, 900, number), chance.lognormal(3, 0.8, number))
    device = np.where(chance.random(number) < 0.08, np.nan, chance.uniform(1, 30, number))
    names = np.array(sorted(set(CATEGORIES)))
    table = pd.DataFrame(
        {
            "payment_id": [f"{day:%Y%m%d}-{one}" for one in range(number)],
            "event_time": day.tz_localize("UTC")
            + pd.Timedelta(hours=4)
            + pd.to_timedelta(chance.uniform(0, 86_400, number), unit="s"),
            "card_id": [f"card-{one:05d}" for one in chance.permutation(20_000)[:number]],
            "merchant_id": [f"shop-{one:04d}" for one in shop],
            "city": "Ghent",
            "country": np.where(shop % 4 == 0, "FR", "BE"),
            "amount": amount.round(2),
            "times_usual_amount": np.where(loud, 15.0, chance.lognormal(0, 0.4, number)),
            "spent_24h": (amount * chance.uniform(1, 2, number)).round(2),
            "payments_1h": 1 + (chance.random(number) < 0.05),
            "payments_24h": 1 + chance.poisson(1, number),
            "small_payments_1h": 0,
            "same_amount_1h": 1,
            "minutes_since_last": chance.exponential(700, number) + 1,
            "travel_kmh": np.where(chance.random(number) < 0.9, 0.0, chance.uniform(1, 40, number)),
            "shop_days": np.where(loud, 0.0, chance.uniform(0, 30, number)),
            "device_days": np.where(loud, 0.0, np.where(online, device, np.nan)),
            "country_days": np.where(loud, 0.0, 30.0),
            "category_share": np.where(loud, 0.01, chance.uniform(0.1, 0.6, number)),
            "hour_share": np.where(loud, 0.01, chance.uniform(0.1, 0.4, number)),
            "history_days": 30.0,
            "channel": np.where(online, "online", "contactless"),
            "category": names[shop % len(names)],
            "stolen": stolen,
        }
    )
    return table.sort_values("event_time", ignore_index=True)


class Bank:
    """A lake, a database and a folder for the fitted monitors, as the services find them."""

    payments_of = staticmethod(payments_of)

    def __init__(self, folder: Path, database: str, setenv: Callable[[str, str], None]) -> None:
        self.folder, self.database = folder, database
        for name, value in {
            "LAKE_ROOT": str(folder / "lake"),
            "MONITORING_ROOT": str(folder / "monitoring"),
            "POSTGRES_HOST": SERVER["host"],
            "POSTGRES_PORT": str(PORT),
            "POSTGRES_DB": database,
            "POSTGRES_USER": SERVER["user"],
            "POSTGRES_PASSWORD": SERVER["password"],
        }.items():
            setenv(name, value)

    def live(
        self,
        first: pd.Timestamp,
        last: pd.Timestamp,
        change: Change = lambda payments: payments,
        thefts: int = 40,
        quiet: float = 0.3,
        lost: float = 0.0,
        version: str = "",
    ) -> None:
        """Writes the scored payments of some days, their alerts and the reports of the thefts.

        One theft in four is reported within the day, the others within four days. Another
        `version` of the scorecard gives every payment the same score.
        """
        card = current()
        for day in pd.date_range(first, last):
            paid = change(payments_of(day, thefts, quiet)).reset_index(drop=True)
            points = card.points({name: paid[name].to_numpy() for name in FEATURES})
            probability = card.probability(points) if not version else np.full(len(paid), 0.002)
            loss = probability * (paid.amount + card.fraud_fee)
            scored = paid.assign(
                fraud_probability=probability.round(6),  # as the stream does
                expected_loss=loss.round(4),
                is_alert=loss > card.review_cost,
                review_cost=card.review_cost,
                model_version=version or card.version,
                event_date=paid.event_time.dt.strftime("%Y-%m-%d"),
            )
            write_deltalake(
                self.folder / "lake/scored_payments",
                scored.drop(columns="stolen"),
                partition_by=["event_date"],
                mode="append",
            )
            self.alert(scored[scored.is_alert])
            told = scored[scored.stolen].reset_index(drop=True)
            told = told[np.arange(len(told)) % 10 >= round(10 * lost)]
            wait = pd.to_timedelta((np.arange(len(told)) * 13) % 97, unit="h")
            self.report(told.assign(reported_at=told.event_time + wait))

    def report(self, payments: pd.DataFrame) -> None:
        with self.connect() as connection:
            connection.cursor().executemany(
                "INSERT INTO fraud_reports (payment_id, card_id, amount, reported_at)"
                " VALUES (%s, %s, %s, %s)",
                payments[["payment_id", "card_id", "amount", "reported_at"]].values.tolist(),
            )

    def alert(self, payments: pd.DataFrame) -> None:
        """What `model_alerts` sends and `store_alerts` writes, which skips known alerts."""
        names = ["payment_id", "event_time", "card_id", "amount", "merchant_id", "category"]
        names += ["channel", "city", "country", "fraud_probability", "expected_loss"]
        rows = payments.astype(object).where(payments.notna(), None).to_dict("records")
        with self.connect() as connection:
            connection.cursor().executemany(
                f"INSERT INTO alerts (alert_id, detector, reasons, model_version, evidence,"
                f" {', '.join(names)}) VALUES ('model:' || %(payment_id)s, 'model', '',"
                f" '{current().version}', %(evidence)s, %({')s, %('.join(names)})s)"
                " ON CONFLICT DO NOTHING",
                [
                    {name: row[name] for name in names}
                    | {"evidence": json.dumps({"values": {name: row[name] for name in FEATURES}})}
                    for row in rows
                ],
            )

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(dbname=self.database, **SERVER)

    def rows(self, sql: str) -> list[tuple]:
        with self.connect() as connection:
            return connection.execute(sql).fetchall()

    def verdicts(self) -> dict[str, list[dict]]:
        return {
            f"{day}": findings
            for day, findings in self.rows("SELECT day, findings FROM monitoring.days ORDER BY 1")
        }


@pytest.fixture(scope="session")
def new_bank() -> Callable[..., Bank]:
    """Makes a bank with its own database, which can be a copy of another one.

    Skips the test unless TEST_POSTGRES_PORT names a server on this computer with the user
    `fraud`, the database `fraud` and the password `local-only`. `make test-postgres` starts one.
    """
    if PORT is None:
        pytest.skip("TEST_POSTGRES_PORT is not set")
    duckdb.sql("INSTALL delta")

    def make(
        folder: Path, database: str, setenv: Callable[[str, str], None], like: str | None = None
    ) -> Bank:
        with psycopg.connect(dbname="postgres", autocommit=True, **SERVER) as connection:
            connection.execute(f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
            connection.execute(f"CREATE DATABASE {database} TEMPLATE {like or 'template1'}")
        bank = Bank(folder, database, setenv)
        if like is None:
            with bank.connect() as connection:
                connection.execute(SCHEMA.read_text())
        return bank

    return make
