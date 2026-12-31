"""The monitoring pipelines on a small made-up bank, each time with another problem.

Skipped unless TEST_POSTGRES_PORT names a server on this computer with the user `fraud`,
the database `fraud` and the password `local-only`. `make test-postgres` starts one.
"""

from __future__ import annotations

import json
import os
import shutil
import threading
from collections.abc import Callable, Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import psycopg
import pytest
from deltalake import write_deltalake

from fraud_prevention_pipeline.features import CATEGORIES, FEATURES
from fraud_prevention_pipeline.scorecard import current

pytest.importorskip("nannyml", reason="NannyML runs on Python 3.12 and older")

PORT = os.environ.get("TEST_POSTGRES_PORT")
pytestmark = pytest.mark.skipif(PORT is None, reason="TEST_POSTGRES_PORT is not set")

SERVER = {"host": "127.0.0.1", "port": PORT, "user": "fraud", "password": "local-only"}
SCHEMA = Path(__file__).resolve().parents[2] / "infra/postgres/schema.sql"

FIRST, LIVE = pd.Timestamp("2026-02-16"), pd.Timestamp("2026-03-02")
LAST = pd.Timestamp("2026-03-05")
PER_DAY, SHOPS, ONLINE_SHOPS = 4_000, 40, 10

Change = Callable[[pd.DataFrame], pd.DataFrame]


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
    """A lake, a database and a folder for the fitted monitors, as the service finds them."""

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
    ) -> None:
        """Writes the scored payments of some days, and the reports of the thefts in them.

        One theft in four is reported within the day, the others within four days.
        """
        card = current()
        for day in pd.date_range(first, last):
            paid = change(payments_of(day, thefts, quiet)).reset_index(drop=True)
            points = card.points({name: paid[name].to_numpy() for name in FEATURES})
            probability = card.probability(points)
            loss = probability * (paid.amount + card.fraud_fee)
            scored = paid.assign(
                fraud_probability=probability.round(6),  # as the stream does
                is_alert=loss > card.review_cost,
                review_cost=card.review_cost,
                event_date=paid.event_time.dt.strftime("%Y-%m-%d"),
            )
            write_deltalake(
                self.folder / "lake/scored_payments",
                scored.drop(columns="stolen"),
                partition_by=["event_date"],
                mode="append",
            )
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


def create(database: str, template: str = "template1") -> None:
    with psycopg.connect(dbname="postgres", autocommit=True, **SERVER) as connection:
        connection.execute(f"DROP DATABASE IF EXISTS {database} WITH (FORCE)")
        connection.execute(f"CREATE DATABASE {database} TEMPLATE {template}")


@pytest.fixture(scope="session")
def past(tmp_path_factory, run_pipeline) -> Iterator[Path]:
    """Two calm weeks and the reference that the pipeline takes from them."""
    duckdb.sql("INSTALL delta")
    folder = tmp_path_factory.mktemp("past")
    create("monitoring_past")
    with pytest.MonkeyPatch.context() as patch:
        bank = Bank(folder, "monitoring_past", patch.setenv)
        with bank.connect() as connection:
            connection.execute(SCHEMA.read_text())
        bank.live(FIRST, LIVE - pd.Timedelta(days=1))
        shutil.copytree(folder / "lake", folder / "before")
        # The last of these days is over when payments of the next one have arrived.
        bank.live(LIVE, LIVE)
        assert "save_reference" in run_pipeline("set_reference")
        assert "save_reference" not in run_pipeline("set_reference")
    with bank.connect() as connection:
        connection.execute("DELETE FROM fraud_reports WHERE payment_id LIKE '20260302%'")
    shutil.rmtree(folder / "lake")
    yield folder
    create("monitoring_past")


@pytest.fixture
def bank(past, tmp_path, monkeypatch) -> Bank:
    """The same two weeks. A test adds what happens afterwards."""
    shutil.copytree(past / "before", tmp_path / "lake")
    shutil.copytree(past / "monitoring", tmp_path / "monitoring")
    create("monitoring_now", template="monitoring_past")
    return Bank(tmp_path, "monitoring_now", monkeypatch.setenv)


def shops_without_device(paid: pd.DataFrame) -> pd.DataFrame:
    broken = paid.merchant_id.isin([f"shop-{one:04d}" for one in range(6)])
    return paid.assign(device_days=paid.device_days.mask(broken))


def every_other_device_hidden(paid: pd.DataFrame) -> pd.DataFrame:
    return paid.assign(device_days=paid.device_days.mask(paid.index % 2 == 0))


def shops_in_cents(paid: pd.DataFrame) -> pd.DataFrame:
    broken = paid.merchant_id.isin([f"shop-{one:04d}" for one in range(12, 16)])
    factor = np.where(broken, 100, 1)
    return paid.assign(amount=paid.amount * factor, spent_24h=paid.spent_24h * factor)


def a_habit_like_fraud(paid: pd.DataFrame) -> pd.DataFrame:
    """Some customers buy in new shops from new devices abroad, and nobody reports it."""
    some = (paid.index % 60 == 0) & ~paid.stolen
    return paid.assign(
        **{name: paid[name].mask(some, 0.0) for name in ("shop_days", "country_days")},
        device_days=paid.device_days.mask(some, 0.0),
        channel=paid.channel.mask(some, "online"),
        amount=paid.amount.mask(some, 400.0),
    )


PROBLEMS = {
    "silent_shops": {"change": shops_without_device},
    "hidden_devices": {"change": every_other_device_hidden},
    "shops_in_cents": {"change": shops_in_cents},
    "missing_payments": {"change": lambda paid: paid[(paid.index % 2 == 0) | paid.stolen]},
    "repeated_payments": {"change": lambda paid: pd.concat([paid, paid.head(5)])},
    "unknown_names": {"change": lambda paid: paid.replace({"category": {"fuel": "gas"}})},
    "inputs_moved": {"change": lambda paid: paid.assign(amount=paid.amount * 1.4)},
    "fraud_changed": {"quiet": 0.9},
    "fraud_wave": {"thefts": 80},
    "reports_missing": {"lost": 0.8},
    "more_alerts": {"change": a_habit_like_fraud},
}


def test_a_calm_bank_has_no_findings(bank, run_pipeline) -> None:
    bank.live(LIVE, LAST)
    outputs = run_pipeline("judge_days", days_per_run=30)
    assert not any(bank.verdicts().values())
    assert len(bank.verdicts()) == 17  # the last day is not over
    assert set(outputs["diagnose"].states.iloc[-1].values()) == {"ok"}
    assert "save_verdicts" not in run_pipeline("judge_days")
    assert bank.rows("SELECT * FROM monitoring.notices") == []


@pytest.mark.parametrize("cause", PROBLEMS)
def test_each_problem_has_its_own_finding(bank, run_pipeline, cause) -> None:
    bank.live(LIVE, LAST, **PROBLEMS[cause])
    outputs = run_pipeline("judge_days", days_per_run=30)
    last = bank.verdicts()["2026-03-04"]
    assert [one["cause"] for one in last] == [cause]
    [finding] = last
    assert finding["since"] >= "2026-03-02"
    assert outputs["diagnose"].states.iloc[-1][finding["area"]] == finding["severity"]
    measured = set(bank.rows("SELECT monitor, subject FROM monitoring.measures"))
    assert {tuple(one) for one in finding["evidence"]} <= measured
    told = [cause for (cause,) in bank.rows("SELECT cause FROM monitoring.notices")]
    assert told == ([cause] if finding["severity"] == "alarm" else [])


def test_broken_data_hides_what_follows_from_it(bank, run_pipeline) -> None:
    """The amounts moved as well, but only because of the unit."""
    bank.live(LIVE, LAST, shops_in_cents)
    states = run_pipeline("judge_days", days_per_run=30)["diagnose"].states.iloc[-1]
    assert (states["data"], states["inputs"], states["fraud"]) == ("alarm", "follows", "ok")


def test_a_day_is_judged_again_when_its_counts_change(bank, run_pipeline) -> None:
    bank.live(LIVE, LAST)
    run_pipeline("judge_days", days_per_run=30)
    late = payments_of(LIVE, 40, 0.3).head(60)
    bank.report(late.assign(reported_at=late.event_time + pd.Timedelta(hours=1)))
    again = run_pipeline("judge_days", days_per_run=30)["days_to_judge"]
    assert again.day.min() == LIVE
    causes = [one["cause"] for one in bank.verdicts()["2026-03-02"]]
    assert causes == ["fraud_changed", "fraud_wave"]  # 60 cards more, none of them with an alert


def test_the_hourly_watch_names_the_hour(bank, run_pipeline) -> None:
    noon = pd.Timestamp("2026-03-03T12:00", tz="UTC")

    def change(paid: pd.DataFrame) -> pd.DataFrame:
        broken = paid.event_time.between(noon, noon + pd.Timedelta(days=1))
        return paid.assign(device_days=paid.device_days.mask(broken))

    bank.live(LIVE, LAST, change)
    shifts = run_pipeline("watch_hours")["find_shifts"]
    shifts = shifts[shifts.signal == "without_device"]
    assert shifts.started_at.tolist() == [
        pd.Timestamp("2026-03-03T12:00"),
        pd.Timestamp("2026-03-04T12:00"),
    ]
    waited = (shifts.found_at - shifts.started_at) / pd.Timedelta(hours=1)
    assert waited.tolist() == [3, 11]
    assert shifts.is_back.tolist() == [False, True]
    assert "save_hours" not in run_pipeline("watch_hours")
    [first, second] = bank.rows("SELECT title FROM monitoring.notices ORDER BY since")
    assert first[0].startswith("Online payments without a device: 100% in place of ")
    assert second[0].startswith("Online payments without a device back at")


def test_evidently_writes_a_report_of_a_day(bank, run_pipeline) -> None:
    bank.live(LIVE, LIVE)
    run_pipeline("report_day", day="2026-03-02")
    [[day, size]] = bank.rows("SELECT day, length(html) FROM monitoring.reports")
    assert f"{day}" == "2026-03-02"
    assert size > 100_000


@pytest.fixture
def webhook() -> Iterator[tuple[str, list[dict], list[int]]]:
    """A server that keeps what it is told. It answers with the next status of its list."""
    messages, statuses = [], []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            messages.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(statuses.pop(0) if statuses else 200)
            self.end_headers()

        def log_message(self, *args) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", messages, statuses
    server.shutdown()
    server.server_close()


def test_a_notice_is_sent_until_it_arrives_and_never_again(
    bank, run_pipeline, webhook, monkeypatch
) -> None:
    url, messages, statuses = webhook
    monkeypatch.setenv("ALERT_WEBHOOK_URL", url)
    bank.live(LIVE, LAST, quiet=0.9)
    statuses.append(503)
    with pytest.raises(OSError, match="503"):
        run_pipeline("judge_days", days_per_run=30)
    late = payments_of(LIVE, 40, 0.3).head(1)
    bank.report(late.assign(reported_at=late.event_time))  # one more verdict on this day
    run_pipeline("judge_days")
    run_pipeline("judge_days")
    assert len(messages) == 2  # the refused one and the same again
    assert messages[0] == messages[1]
    assert messages[0]["text"].startswith("*The scorecard finds ")
