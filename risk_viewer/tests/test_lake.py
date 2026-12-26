from datetime import timedelta

import pyarrow as pa
import pytest
from conftest import DAYS, NOW

from risk_viewer.lake import Lake, NoPayments, days_before


def test_now_is_the_time_of_the_newest_payment(lake: Lake) -> None:
    assert lake.now() == NOW


@pytest.mark.parametrize("young_lake", ["first minutes", "new day"], indirect=True)
def test_a_day_counts_from_its_commit(young_lake: Lake) -> None:
    assert young_lake.now() == NOW - timedelta(minutes=10_000)


@pytest.mark.parametrize("young_lake", ["created"], indirect=True)
def test_an_empty_table_has_no_newest_payment(young_lake: Lake) -> None:
    assert young_lake.ready
    with pytest.raises(NoPayments):
        young_lake.now()


def test_summary_counts_the_period(lake: Lake) -> None:
    totals = lake.summary(days_before(NOW, 1))
    assert (totals["payments"], totals["cards"]) == (1440, 100)
    assert (totals["alerts"], totals["amount_flagged"]) == (24, 2400)


def test_the_waiting_time_is_that_of_the_newest_payments(lake: Lake) -> None:
    assert lake.summary(days_before(NOW, 7))["score_ms"] == 40


def test_hours_are_full_and_in_the_time_zone_of_the_simulation(lake: Lake) -> None:
    until = NOW - timedelta(minutes=30)
    for since, first, count in (
        (days_before(NOW, 1), "2026-03-01T12:00:00", 23),
        (days_before(until, 1), "2026-03-01T12:00:00", 23),
        (days_before(NOW, 1) + timedelta(minutes=1), "2026-03-01T13:00:00", 22),
    ):
        hours = lake.per_hour(since, until)
        assert [row["payments"] for row in hours] == [60] * count
        assert (hours[0]["time"], hours[-1]["time"]) == (first, "2026-03-02T10:00:00")


def test_cities_count_payments_and_alerts(lake: Lake) -> None:
    ghent, brussels = lake.cities(days_before(NOW, 1))
    assert (ghent["city"], ghent["payments"], ghent["alerts"]) == ("Ghent", 1416, 0)
    assert (brussels["city"], brussels["payments"], brussels["alerts"]) == ("Brussels", 24, 24)


def test_history_ends_at_the_given_time(lake: Lake) -> None:
    until = NOW - timedelta(minutes=100)
    rows = lake.history("card_id", "card-00007", until, limit=3)
    assert [row["payment_id"] for row in rows] == ["p-307", "p-207", "p-107"]


def test_history_knows_two_fields(lake: Lake) -> None:
    with pytest.raises(ValueError, match="No history by city"):
        lake.history("city", "Ghent", NOW, limit=3)


def test_a_payment_is_found_by_its_day(lake: Lake) -> None:
    payment = lake.payment("p-60", NOW - timedelta(minutes=60))
    assert payment["fraud_probability"] == 0.6
    assert lake.payment("p-60", NOW - timedelta(days=3)) is None


def test_outcomes_cover_a_period(lake: Lake, reports: pa.Table) -> None:
    until = days_before(NOW, 7)
    result = lake.outcomes(reports, days_before(until, 7), until)
    # A week has 168 alerts, 84 of them reported, and one fraud had none.
    assert (result["payments"], result["alerts"]) == (7 * 1440, 168)
    assert (result["caught"], result["fraud"]) == (84, 85)
    assert (result["amount_caught"], result["amount_missed"]) == (8400, 100)


def test_reliability_compares_bands(lake: Lake, reports: pa.Table) -> None:
    until = days_before(NOW, 7)
    low, high = lake.reliability(reports, days_before(until, 7), until)
    assert (low["band"], high["band"]) == (0, 4)
    assert (low["predicted"], high["predicted"]) == pytest.approx((0.0004, 0.6))
    assert (low["reported"], high["reported"]) == pytest.approx((1 / 9912, 0.5))


def test_what_if_answers_for_every_limit(lake: Lake, reports: pa.Table) -> None:
    until = days_before(NOW, 7)
    everything, some, nothing = lake.what_if(
        reports, [0.01, 5.0, 100.0], days_before(until, 7), until
    )
    assert (everything["alerts_per_day"], everything["recall"]) == (1440, 1.0)
    assert (some["alerts_per_day"], some["precision"]) == (24, 0.5)
    assert some["recall"] == pytest.approx(84 / 85)
    assert (nothing["alerts_per_day"], nothing["recall"], nothing["precision"]) == (0, 0, None)


def test_nobody_reported_anything_yet(lake: Lake) -> None:
    nothing = pa.table({"payment_id": pa.array([], pa.string())})
    since = days_before(NOW, 7)
    assert lake.outcomes(nothing, since, NOW)["fraud"] == 0
    assert lake.what_if(nothing, [5.0], since, NOW)[0]["recall"] is None


def test_schemes_follow_each_fraud_to_its_end(lake: Lake, reports: pa.Table) -> None:
    truth = pa.table(
        {
            "payment_id": ["p-0", "p-60", "p-7", "not scored"],
            "scheme": ["card_testing", "stolen_number", "stolen_number", "stolen_number"],
            "amount": [1.0, 100.0, 50.0, 9.0],
        }
    )
    alerts = pa.table(
        {"payment_id": ["p-0", "p-60", "p-60"], "detector": [*["card_testing"] * 2, "model"]}
    )
    stolen, testing = lake.schemes(truth, alerts, reports)
    assert (stolen["payments"], stolen["by_model"], stolen["missed"]) == (2, 1, 1)
    assert (testing["by_model"], testing["by_device_only"], testing["reported"]) == (0, 1, 1)


def test_columns_and_storage(lake: Lake) -> None:
    assert lake.columns(["amount", "channel"], days_before(NOW, 2)).shape == (2880, 2)
    assert lake.storage()["files"] == DAYS + 1


def test_a_missing_table_is_not_ready(tmp_path) -> None:
    assert not Lake(str(tmp_path)).ready
