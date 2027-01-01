from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest
from deltalake import write_deltalake

from fraud_prevention_pipeline.features import FEATURES, observe
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import FEWEST_IN_AN_HOUR, lake


@pytest.fixture
def paid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, payment) -> Callable[..., None]:
    """Writes payments of new cards to a lake, as the stream does."""
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))

    def write(time: datetime, count: int = 1, **fields: object) -> None:
        text = time.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        rows = [payment(event_time=text, amount=20.0 + one) for one in range(count)]
        features = pd.DataFrame([observe(None, row)[0] for row in rows])
        for name in ("minutes_since_last", "travel_kmh", "device_days"):
            features[name] = features[name].astype("float64")
        card = current()
        score = card.probability(card.points(features.to_dict("list"))).round(6)
        table = features.assign(
            payment_id=[row["payment_id"] for row in rows],
            event_time=time,
            event_date=f"{time:%Y-%m-%d}",
            fraud_probability=score,
            expected_loss=score * (features.amount + card.fraud_fee),
            review_cost=card.review_cost,
            is_alert=score * (features.amount + card.fraud_fee) > card.review_cost,
            model_version=card.version,
        )
        place = tmp_path / "lake" / "scored_payments"
        write_deltalake(place, table.assign(**fields), partition_by=["event_date"], mode="append")

    return write


NOON = datetime(2026, 3, 2, 12, tzinfo=UTC)


@pytest.fixture
def one_payment(paid, tmp_path) -> Path:
    paid(NOON)
    return tmp_path


@pytest.mark.usefixtures("one_payment")
def test_a_day_of_the_bank_starts_at_four() -> None:
    found = lake().execute("SELECT day FROM payments('2026-03-02', '2026-03-02')").fetchall()
    assert found == [(date(2026, 3, 2),)]
    yesterday = date(2026, 3, 2) - timedelta(days=1)
    assert not lake().execute("FROM payments($1, $1)", [yesterday]).fetchall()


def test_a_query_larger_than_its_memory_goes_on_from_disk(one_payment, monkeypatch) -> None:
    """A container runs the blocks in a folder where they may not write."""
    closed = one_payment / "closed"
    closed.mkdir(mode=0o555)
    monkeypatch.chdir(closed)
    connection = lake()
    connection.execute("SET memory_limit = '40MB'")
    [(rows,)] = connection.execute(
        "SELECT count(*) FROM (SELECT hash(range) AS x FROM range(8_000_000) ORDER BY x OFFSET 1)"
    ).fetchall()
    assert rows == 7_999_999
    assert not list(closed.iterdir())


def test_a_few_payments_from_the_future_do_not_move_the_clock(paid) -> None:
    for hours in range(3):
        paid(NOON + timedelta(hours=hours), FEWEST_IN_AN_HOUR)
    paid(NOON + timedelta(days=1), FEWEST_IN_AN_HOUR)
    paid(datetime(2031, 1, 1, tzinfo=UTC), FEWEST_IN_AN_HOUR - 1)
    [(clock,)] = lake().execute("SELECT bank_clock()").fetchall()
    assert clock == NOON + timedelta(days=1)
    days = lake().execute("SELECT day, payments FROM full_days()").fetchall()
    assert days == [(date(2026, 3, 2), 3 * FEWEST_IN_AN_HOUR)]


def test_payments_of_an_older_scorecard_get_a_score_of_this_one(paid) -> None:
    """All of them have the same features twice, and only the version says which score counts."""
    card = current()
    paid(NOON, 5)
    paid(NOON, 5, model_version="old", fraud_probability=0.9, review_cost=1e-9, is_alert=True)
    columns = "model_version, amount, fraud_probability, review_cost, is_alert"
    for name, count in (("scored", 5), ("payments", 10)):
        rows = lake().execute(f"SELECT DISTINCT {columns[15:]} FROM {name}($1, $1)", [NOON.date()])
        assert len(rows.fetchall()) == count, name
    rows = lake().execute(f"SELECT {columns} FROM scored($1, $1)", [NOON.date()]).fetchall()
    assert {cost for *_, cost, _ in rows} == {card.review_cost}
    assert {version for version, *_ in rows} == {card.version, "old"}


def test_the_score_of_this_scorecard_stays_as_the_stream_gave_it(paid) -> None:
    """The cost of a review can change while the stream runs, and so do the alerts."""
    paid(NOON, 5, review_cost=1e-9, is_alert=True, fraud_probability=0.123456)
    rows = lake().execute("FROM scored($1, $1)", [NOON.date()]).df()
    assert rows.is_alert.all()
    assert rows.fraud_probability.eq(0.123456).all()
    assert rows.review_cost.eq(1e-9).all()
    assert list(rows[list(FEATURES)].columns) == list(FEATURES)
