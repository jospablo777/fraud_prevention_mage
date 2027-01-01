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

from fraud_prevention_pipeline.blocks import block, load, run_pipeline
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


def nobody_pays_online(paid: pd.DataFrame) -> pd.DataFrame:
    return paid.assign(channel="contactless", device_days=np.nan)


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
    assert "save_reference" in run_pipeline("set_reference")
    run_pipeline("judge_days", days_per_run=30)
    assert len(bank.verdicts()) == 8
    assert not any(bank.verdicts().values())


def test_only_the_days_of_the_reference_say_what_is_usual(bank) -> None:
    """The lake drops the days before them at some point, and no verdict may depend on when."""
    bank.live(LIVE, LIVE)
    usual = block("usual_reports", "data_loader")
    days = pd.DataFrame({"day": pd.date_range(FIRST, LIVE - pd.Timedelta(days=1))})
    before = usual(days)
    bank.live(FIRST - pd.Timedelta(days=14), FIRST - pd.Timedelta(days=8), thefts=80, quiet=0)
    bank.live(LIVE + pd.Timedelta(days=1), LAST, thefts=80, quiet=1)
    pd.testing.assert_frame_equal(usual(days), before)


def test_a_calm_week_is_one_standard_deviation_from_the_reference() -> None:
    """The 14 days of the reference are a sample as well. Taken as exact, they give 1.3."""
    compare = load("count_reports", "transformer")[0].__globals__
    chance = np.random.default_rng(1)
    told = np.outer([25, 5, 2, 1, 1, 1, 1], [0.7, 0.3])  # cards by delay, with and without alert
    ages = np.arange(len(told))
    found = []
    for _ in range(1_000):
        then, now = (chance.poisson(told, (days, *told.shape)).cumsum(axis=1) for days in (14, 7))
        cards = np.array([then[: 14 - age, age].sum(axis=0) for age in ages])
        usual = cards / (14 - ages)[:, None]
        alerted, missed = now[ages, ages].sum(axis=0)
        sums = pd.Series(
            {
                "alerted": alerted,
                "total": alerted + missed,
                "usual_alerted": usual[:, 0].sum(),
                "usual": usual.sum(),
                "behind": (usual.sum(axis=1) * cards.sum(axis=1)).sum(),
            }
        )
        rows = [compare[name](LIVE, [sums]) for name in ("_total", "_share")]
        found.append([row["detail"]["deviations"] for row in rows])
    assert np.std(found, axis=0) == pytest.approx([1, 1], abs=0.07)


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


def test_a_day_without_any_device_is_judged(bank) -> None:
    """NannyML has no distance for a column without values."""
    bank.live(LIVE, LIVE, lambda paid: paid.assign(device_days=np.nan))
    bank.live(LIVE + pd.Timedelta(days=1), LAST, nobody_pays_online)
    run_pipeline("judge_days", days_per_run=30)
    causes = {day: [one["cause"] for one in found] for day, found in bank.verdicts().items()}
    assert causes["2026-03-02"] == ["silent_shops"]
    assert "inputs_moved" in causes["2026-03-04"]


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


def test_a_large_bank_is_judged_in_several_runs(bank) -> None:
    """Fourteen days of 60,000 cards at once took 2.3 GB."""
    bank.live(LIVE, LAST)
    days = block("days_to_judge", "data_loader")
    waiting = days(days_per_run=30, payments_per_run=10**9)
    four = int(waiting.payments.head(4).sum())
    for most, count in ((four, 4), (four - 1, 3), (1, 1)):
        found = days(days_per_run=30, payments_per_run=most)
        assert found.day.tolist() == waiting.day.head(count).tolist()
    assert len(days(days_per_run=2, payments_per_run=10**9)) == 2


def test_a_wrong_date_does_not_move_the_clock_of_the_bank(bank) -> None:
    bank.live(LIVE, LAST)
    days, hours = block("days_to_judge", "data_loader"), block("hours_so_far", "data_loader")
    before = days(days_per_run=30, payments_per_run=10**9), hours()
    odd = bank.payments_of(LIVE, 0, 0).head(3)
    odd = odd.assign(payment_id=["a", "b", "c"], event_time=pd.Timestamp("2031-01-01", tz="UTC"))
    bank.live(LIVE, LIVE, lambda _: odd)
    bank.report(odd.assign(reported_at=odd.event_time))
    after = days(days_per_run=30, payments_per_run=10**9), hours()
    for old, new in zip(before, after, strict=True):
        pd.testing.assert_frame_equal(old, new)


def test_a_reference_is_set_again_when_its_files_are_lost(bank) -> None:
    bank.live(LIVE, LIVE)
    days = block("reference_days", "data_loader")
    assert days().empty
    shutil.rmtree(bank.folder / "monitoring")
    assert len(days()) == 14


def test_a_bank_with_hardly_any_fraud_waits(new_bank, tmp_path, monkeypatch) -> None:
    bank = new_bank(tmp_path, "monitoring_small", monkeypatch.setenv)
    bank.live(FIRST, LIVE, thefts=3)
    outputs = run_pipeline("set_reference")
    assert set(outputs) == {"reference_days", "reference_payments", "usual_reports"}


def test_a_new_scorecard_is_compared_with_itself(new_bank, tmp_path, monkeypatch) -> None:
    """The stream scored the days of the reference with the scorecard before it."""
    bank = new_bank(tmp_path, "monitoring_release", monkeypatch.setenv)
    bank.live(FIRST - pd.Timedelta(days=7), LIVE - pd.Timedelta(days=1), version="1.9.0")
    bank.live(LIVE, LAST)
    assert "save_reference" in run_pipeline("set_reference")
    run_pipeline("judge_days", days_per_run=30)
    assert len(bank.verdicts()) == 17
    assert not any(bank.verdicts().values())
    assert run_pipeline("watch_hours")["find_shifts"].empty


def test_an_hour_is_counted_again_while_payments_come_late(bank) -> None:
    """One of the partitions of Kafka is two and a half days behind the others."""
    late = pd.Timestamp("2026-03-03T16:00", tz="UTC")

    def behind(paid: pd.DataFrame) -> pd.Series:
        return (paid.card_id.str[-1].astype(int) % 3 == 0) & (paid.event_time >= late)

    def counted() -> int:
        [[payments]] = bank.rows(
            "SELECT sum(value)::int FROM monitoring.hours WHERE signal = 'payments'"
            " AND hour >= '2026-03-03T16:00Z'"
        )
        return payments

    bank.live(LIVE, LAST, lambda paid: paid[~behind(paid)])
    assert run_pipeline("watch_hours")["find_shifts"].signal.tolist() == ["payments"]
    assert bank.rows("SELECT * FROM monitoring.notices") == []
    first = counted()
    days = pd.date_range(late.date(), LAST)
    bank.live(days[0], LAST, lambda paid: paid[behind(paid)])
    assert run_pipeline("watch_hours")["find_shifts"].empty
    assert bank.rows("SELECT * FROM monitoring.notices") == []
    times = pd.concat([bank.payments_of(day, 40, 0.3) for day in days]).event_time
    last = bank.rows("SELECT max(hour) FROM monitoring.hours")[0][0]
    assert first < counted() == times.between(late, last + pd.Timedelta(hours=1)).sum()


@pytest.mark.parametrize("lasts", [4, 24])
def test_the_hourly_watch_names_the_hours(bank, lasts) -> None:
    begin = pd.Timestamp("2026-03-03T12:00", tz="UTC")
    end = begin + pd.Timedelta(hours=lasts)

    def change(paid: pd.DataFrame) -> pd.DataFrame:
        broken = (paid.event_time >= begin) & (paid.event_time < end)
        return paid.assign(device_days=paid.device_days.mask(broken))

    bank.live(LIVE, LAST, change)
    shifts = run_pipeline("watch_hours")["find_shifts"]
    shifts = shifts[shifts.signal == "without_device"]
    assert shifts.started_at.dt.tz_localize("UTC").tolist() == [begin, end]
    waited = (shifts.found_at - shifts.started_at) / pd.Timedelta(hours=1)
    assert waited.tolist() == [3, 2]
    assert shifts.is_back.tolist() == [False, True]
    assert bank.rows("SELECT * FROM monitoring.notices") == []  # until a second look agrees
    assert "tell_people" in run_pipeline("watch_hours")
    assert "save_hours" not in run_pipeline("watch_hours")
    [first, second] = bank.rows("SELECT title, text FROM monitoring.notices ORDER BY since")
    assert first[0].startswith("Online payments without a device: 100% in place of ")
    assert first[1].startswith("The change began around 03 March, 12:00 UTC.")
    assert second[0].startswith("Online payments without a device back at")
    assert second[1].startswith(f"The change ended around {end:%d %B, %H:%M} UTC.")


def watched(moved: np.ndarray, chance: np.random.Generator) -> pd.DataFrame:
    """The hours after two calm weeks, with the share of payments online moved by so much.

    At night the bank has a tenth of the payments, so this share varies more.
    """
    hour = pd.date_range("2026-02-16T04:00", periods=24 * 14 + len(moved), freq="h")
    payments = chance.poisson(1650 - 1350 * np.cos((hour.hour - 3) * np.pi / 12))
    online = 0.33 + np.concatenate([np.zeros(24 * 14), moved])
    hours = pd.DataFrame({"hour": hour, "payments": payments.astype(float)})
    hours["online"] = chance.binomial(payments, online) / payments
    for name in ("without_device", "amount", "score", "alerts"):
        hours[name] = chance.normal(10, 0.01, len(hour))
    return hours.assign(is_reference=hour < "2026-03-02T04:00")


@pytest.mark.parametrize("seed", range(6))
def test_a_change_that_lasts_is_not_called_over(seed) -> None:
    moved = np.where(np.arange(24 * 14) < 56, 0, 0.04)
    hours = watched(moved, np.random.default_rng(seed))
    [shift] = block("find_shifts", "transformer")(hours).itertuples()
    assert (shift.signal, shift.is_back) == ("online", False)
    assert abs(shift.started_at - pd.Timestamp("2026-03-04T12:00")) <= pd.Timedelta(hours=3)


@pytest.mark.parametrize("seed", range(6))
def test_a_quiet_night_is_not_the_end(seed) -> None:
    """Players of a new game buy credits by day, and the scorecard takes them for bots.

    All but a few of them sleep. So the first night may look like the end, and no later one.
    """
    chance = np.random.default_rng(seed)
    hours = watched(np.zeros(24 * 12), chance)
    played = np.where(hours.hour >= "2026-03-04T12:00", 50 * (hours.payments / 1650) ** 2, 0)
    hours["alerts"] = chance.poisson(7 + played).astype(float)
    shifts = block("find_shifts", "transformer")(hours)
    assert shifts.is_back.tolist() in ([False], [False, True, False])


@pytest.mark.parametrize("seed", range(6))
def test_a_change_that_returns_is_found_again(seed) -> None:
    hour = np.arange(24 * 8)
    moved = np.where((hour >= 30) & (hour < 42) | (hour >= 47), 0.1, 0)
    shifts = block("find_shifts", "transformer")(watched(moved, np.random.default_rng(seed)))
    assert shifts.is_back.tolist() == [False, True, False]


@pytest.mark.parametrize("seed", range(40))
def test_each_change_ends_once(seed) -> None:
    """Three changes that fade, turn around or follow each other, and hours without payments."""
    chance = np.random.default_rng(seed)
    moved, begin = np.zeros(24 * 20), chance.integers(5, 30)
    for _ in range(3):
        lasts, size = (
            chance.choice([4, 8, 24, 72]),
            chance.choice([-1, 1]) * chance.uniform(0.03, 0.15),
        )
        moved[begin : begin + lasts] = size
        moved[begin + lasts // 3 : begin + lasts] *= chance.uniform(0.3, 1)
        begin += lasts + chance.choice([0, 3, 12, 48])
    hours = watched(moved, chance)
    silent = 24 * 14 + chance.integers(0, begin)
    hours.loc[silent : silent + 5, "online"] = np.nan
    shifts = block("find_shifts", "transformer")(hours)
    assert shifts.started_at.is_monotonic_increasing
    assert shifts["value"].notna().all()
    ends = shifts.is_back
    assert ends.empty or (ends.iloc[-1] and not ends.iloc[0])
    assert not (ends & ends.shift(fill_value=False)).any()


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
