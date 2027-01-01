"""The monitoring pipelines on a small made-up bank, each time with another problem.

The bank comes from `conftest.py`.
"""

from __future__ import annotations

import json
import shutil
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from fraud_prevention_pipeline.blocks import block, run_pipeline
from fraud_prevention_pipeline.features import MEMORY_DAYS

pytest.importorskip("nannyml", reason="NannyML runs on Python 3.12 and older")

FIRST, LIVE = pd.Timestamp("2026-02-16"), pd.Timestamp("2026-03-02")
LAST = pd.Timestamp("2026-03-05")


@pytest.fixture(scope="session")
def past(new_bank, tmp_path_factory) -> Path:
    """Three calm weeks. The pipeline takes the last two of them as the reference."""
    folder = tmp_path_factory.mktemp("past")
    with pytest.MonkeyPatch.context() as patch:
        bank = new_bank(folder, "monitoring_past", patch.setenv)
        bank.live(FIRST - pd.Timedelta(days=7), LIVE - pd.Timedelta(days=1))
        shutil.copytree(folder / "lake", folder / "before")
        # The last of these days is over when payments of the next one have arrived.
        bank.live(LIVE, LIVE)
        assert "save_reference" in run_pipeline("set_reference")
        assert "save_reference" not in run_pipeline("set_reference")
    with bank.connect() as connection:
        connection.execute("DELETE FROM fraud_reports WHERE payment_id LIKE '20260302%'")
    shutil.rmtree(folder / "lake")
    return folder


@pytest.fixture
def bank(past, new_bank, tmp_path, monkeypatch):
    """The same three weeks. A test adds what happens afterwards."""
    shutil.copytree(past / "before", tmp_path / "lake")
    shutil.copytree(past / "monitoring", tmp_path / "monitoring")
    return new_bank(tmp_path, "monitoring_now", monkeypatch.setenv, like="monitoring_past")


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


def test_days_that_hardly_know_the_cards_are_no_reference(new_bank, tmp_path, monkeypatch) -> None:
    """A stream that starts empty on the first test day needs three weeks to know its cards."""
    bank = new_bank(tmp_path, "monitoring_young", monkeypatch.setenv)
    days = block("reference_days", "data_loader")

    def young(paid: pd.DataFrame) -> pd.DataFrame:
        known = (paid.event_time - paid.event_time.min()) / pd.Timedelta(days=1)
        since_start = (paid.event_time.min().tz_localize(None).normalize() - FIRST).days
        return paid.assign(history_days=(since_start + known).clip(upper=MEMORY_DAYS))

    known = FIRST + pd.Timedelta(days=21)
    bank.live(FIRST, known + pd.Timedelta(days=5), young)
    assert days().empty
    bank.live(known + pd.Timedelta(days=6), known + pd.Timedelta(days=8), young)
    found = days().day
    assert (found.min(), len(found)) == (known, 7)


def test_a_calm_bank_has_no_findings(bank) -> None:
    bank.live(LIVE, LAST)
    outputs = run_pipeline("judge_days", days_per_run=30)
    assert not any(bank.verdicts().values())
    assert len(bank.verdicts()) == 17  # the last day is not over
    assert set(outputs["diagnose"].states.iloc[-1].values()) == {"ok"}
    assert "save_verdicts" not in run_pipeline("judge_days")
    assert bank.rows("SELECT * FROM monitoring.notices") == []


@pytest.mark.parametrize("cause", PROBLEMS)
def test_each_problem_has_its_own_finding(bank, cause) -> None:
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


def test_broken_data_hides_what_follows_from_it(bank) -> None:
    """The amounts moved as well, but only because of the unit."""
    bank.live(LIVE, LAST, shops_in_cents)
    states = run_pipeline("judge_days", days_per_run=30)["diagnose"].states.iloc[-1]
    assert (states["data"], states["inputs"], states["fraud"]) == ("alarm", "follows", "ok")


def test_a_day_is_judged_again_when_its_counts_change(bank) -> None:
    bank.live(LIVE, LAST)
    run_pipeline("judge_days", days_per_run=30)
    late = bank.payments_of(LIVE, 40, 0.3).head(60)
    bank.report(late.assign(reported_at=late.event_time + pd.Timedelta(hours=1)))
    again = run_pipeline("judge_days", days_per_run=30)["days_to_judge"]
    assert again.day.min() == LIVE
    causes = [one["cause"] for one in bank.verdicts()["2026-03-02"]]
    assert causes == ["fraud_changed", "fraud_wave"]  # 60 cards more, none of them with an alert


def test_the_hourly_watch_names_the_hour(bank) -> None:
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


def test_evidently_writes_a_report_of_a_day(bank) -> None:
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


def test_a_notice_is_sent_until_it_arrives_and_never_again(bank, webhook, monkeypatch) -> None:
    url, messages, statuses = webhook
    monkeypatch.setenv("ALERT_WEBHOOK_URL", url)
    bank.live(LIVE, LAST, quiet=0.9)
    statuses.append(503)
    with pytest.raises(OSError, match="503"):
        run_pipeline("judge_days", days_per_run=30)
    late = bank.payments_of(LIVE, 40, 0.3).head(1)
    bank.report(late.assign(reported_at=late.event_time))  # one more verdict on this day
    run_pipeline("judge_days")
    run_pipeline("judge_days")
    assert len(messages) == 2  # the refused one and the same again
    assert messages[0] == messages[1]
    assert messages[0]["text"].startswith("*The scorecard finds ")
