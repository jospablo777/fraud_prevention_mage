"""Reading and calibrating, on payments made up here. The real file is 151 MB."""

import numpy as np
import polars as pl
import pytest

from fraud_ml import calibration, ulb


@pytest.fixture
def csv(tmp_path):
    """Payments out of order, with a repeated row, as in the data set."""
    rng = np.random.default_rng(2)
    seconds = np.sort(rng.integers(0, 4000, 1000))
    columns = {"Time": seconds} | {f"V{n}": rng.normal(size=1000) for n in range(1, 29)}
    columns |= {
        "Amount": rng.gamma(1.0, 50.0, 1000).round(2),
        "Class": (rng.random(1000) < 0.1) * 1,
    }
    frame = pl.DataFrame(columns)
    path = tmp_path / "payments.csv"
    pl.concat([frame.reverse(), frame.head(3)]).write_csv(path)
    return path


def test_repeated_rows_are_dropped_and_the_rest_is_in_order(csv) -> None:
    payments = ulb.load(csv)
    assert len(payments) == 1000
    assert (np.diff(payments.seconds) >= 0).all()
    assert payments.summary()["fraud"] == payments.is_fraud.sum()


def test_a_split_never_divides_a_second(csv) -> None:
    payments = ulb.load(csv)
    split = ulb.split_by_time(payments)
    assert len(split.train) + len(split.validation) + len(split.test) == len(payments)
    assert split.train.seconds[-1] < split.validation.seconds[0]
    assert split.validation.seconds[-1] < split.test.seconds[0]


def test_a_missing_file_names_the_command_that_fetches_it(tmp_path) -> None:
    with pytest.raises(FileNotFoundError, match="make data"):
        ulb.load(tmp_path / "nothing.csv")


def test_the_rhythm_shows_the_busy_hour() -> None:
    rng = np.random.default_rng(4)
    noon = rng.normal(12.125 * 3600, 600, 5000)
    found = calibration.rhythm(np.concatenate([rng.uniform(0, 86_400, 20_000), noon]), 20)
    assert found.mean() == pytest.approx(1)
    assert found.argmax() == 48


def test_steady_payments_have_no_bursts() -> None:
    rng = np.random.default_rng(5)
    steady = np.sort(rng.uniform(0, 100_000, 100_000))
    assert np.abs(calibration.relative_variance(steady)).max() < 0.01


def test_the_fit_finds_the_burst_it_was_given(monkeypatch) -> None:
    given = calibration.wandering_rate(calibration.WINDOWS, 0.04, 45.0)
    monkeypatch.setattr(calibration, "relative_variance", lambda _: given)
    found = calibration.bursts(np.empty(0))
    assert found["deviation"] == pytest.approx(0.2, abs=1e-3)
    assert found["memory_seconds"] == pytest.approx(45.0, abs=0.1)


def test_alike_frauds_are_linked_through_the_ones_between_them() -> None:
    seconds = np.array([0.0, 1500.0, 3000.0, 3100.0, 9000.0])
    alike = np.ones((5, 5), bool)
    alike[3] = alike[:, 3] = np.arange(5) == 3
    assert calibration.link(seconds, alike).tolist() == [0, 0, 0, 3, 4]
