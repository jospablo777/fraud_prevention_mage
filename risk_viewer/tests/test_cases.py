"""Runs the queries against a real PostgreSQL with the schema of `infra/postgres`.

Skipped unless TEST_POSTGRES_PORT names a server on this computer with the user `fraud`,
whose password is `local-only`. Every test gets its own database.
"""

import json
import os
from datetime import date
from pathlib import Path

import psycopg
import pytest

from fraud_prevention_pipeline.monitoring import TABLES
from risk_viewer import cases
from risk_viewer.settings import settings

PORT = os.environ.get("TEST_POSTGRES_PORT")
SERVER = {"host": "127.0.0.1", "port": PORT, "user": "fraud", "password": "local-only"}
SCHEMA = Path(__file__).resolve().parents[2] / "infra/postgres/schema.sql"
ALERT = """
    INSERT INTO alerts (alert_id, detector, payment_id, event_time, card_id, amount, merchant_id,
        category, channel, city, country, fraud_probability, expected_loss, reasons, evidence,
        model_version)
    VALUES (%(detector)s || ':' || %(payment)s, %(detector)s, %(payment)s,
        timestamptz '2026-03-02 12:00Z' - make_interval(days => %(days)s), 'card-1', 100, 'shop-1',
        'electronics', 'online', 'Ghent', 'BE', %(probability)s, %(probability)s * 125,
        %(detector)s || ' reasons', '{"of": "it"}', '2.0.0')
"""

pytestmark = pytest.mark.skipif(PORT is None, reason="TEST_POSTGRES_PORT is not set")


@pytest.fixture(autouse=True)
def database(monkeypatch):
    name = f"test_{os.getpid()}"
    with psycopg.connect(**SERVER, dbname="fraud", autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {name}")
        try:
            with psycopg.connect(**SERVER, dbname=name) as connection:
                fill(connection)
            for field, value in (*SERVER.items(), ("db", name)):
                monkeypatch.setattr(settings(), f"postgres_{field}", value)
            yield
        finally:
            admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


def fill(connection: psycopg.Connection) -> None:
    """Five flagged payments. Both detectors found the first. The last two are closed."""
    connection.execute(SCHEMA.read_text())
    for detector, payment, probability, days in (
        ("model", "p-1", 0.9, 0),
        ("card_testing", "p-1", 0.9, 0),
        ("model", "p-2", 0.2, 0),
        ("card_testing", "p-3", 0.01, 6),
        ("model", "reported", 0.8, 1),
        ("model", "old", 0.7, 8),
    ):
        values = {"detector": detector, "payment": payment}
        connection.execute(ALERT, values | {"probability": probability, "days": days})
    connection.execute(
        "INSERT INTO fraud_reports (payment_id, card_id, amount, reported_at)"
        " VALUES ('reported', 'card-1', 100, '2026-03-02 09:00Z')"
    )


def listed(**options) -> list[str]:
    return [case["payment_id"] for case in cases.queue(**options)]


def test_two_alerts_on_one_payment_are_one_case() -> None:
    first = cases.queue()[0]
    assert (first["payment_id"], first["detectors"]) == ("p-1", "model + card_testing")
    assert first["reasons"] == "card_testing reasons; model reasons"
    assert set(first["evidence"]) == {"model", "card_testing"}
    assert first["amount"] == 100.0


def test_a_case_closes_with_a_report_or_after_a_week() -> None:
    assert listed() == ["p-1", "p-2", "p-3"]
    assert listed(only_open=False) == ["p-1", "reported", "old", "p-2", "p-3"]
    open_cases = cases.open_cases()
    assert open_cases["cases"] == 3
    assert open_cases["expected"] == pytest.approx(111)


def test_the_queue_filters_by_detector() -> None:
    assert listed(detector="model") == ["p-1", "p-2"]
    assert listed(detector="card_testing") == ["p-1", "p-3"]


def test_the_queue_has_four_orders() -> None:
    """A large payment with a low risk has the largest loss of all."""
    with psycopg.connect(**SERVER, dbname=settings().postgres_db) as connection:
        values = {"detector": "model", "payment": "large", "probability": 0.0496, "days": 2}
        connection.execute(ALERT, values)
        connection.execute("UPDATE alerts SET expected_loss = 500 WHERE payment_id = 'large'")
    assert listed(order="loss") == ["large", "p-1", "p-2", "p-3"]
    assert listed(order="risk") == ["p-1", "p-2", "large", "p-3"]
    # A probability of 4.96% reads 5.0% on a page, where the medium level begins.
    assert listed(order="level") == listed() == ["p-1", "large", "p-2", "p-3"]
    assert listed(order="newest") == ["p-1", "p-2", "large", "p-3"]


def test_the_latest_decision_counts() -> None:
    cases.decide("p-2", "fraud", "ana", "")
    cases.decide("p-2", "genuine", "luis", "the cardholder confirmed it")
    assert listed() == ["p-1", "p-3"]
    [decided] = [case for case in cases.queue(only_open=False) if case["payment_id"] == "p-2"]
    assert (decided["decision"], decided["analyst"]) == ("genuine", "luis")


def test_a_decision_outside_the_two_options_is_refused() -> None:
    with pytest.raises(psycopg.errors.CheckViolation):
        cases.decide("p-2", "unsure", "ana", "")


def test_the_verdict_is_that_of_the_newest_scorecard() -> None:
    assert cases.verdict() is None
    with psycopg.connect(**SERVER, dbname=settings().postgres_db) as connection:
        connection.execute(TABLES)
        assert cases.verdict() is None
        for version, set_at, day in (
            ("1", "2026-01-01", "2026-03-09"),
            ("2", "2026-02-01", "2026-03-02"),
        ):
            connection.execute(
                "INSERT INTO monitoring.reference"
                " VALUES (%s, '2026-01-01', '2026-01-14', '{}', %s)",
                [version, set_at],
            )
            connection.execute(
                "INSERT INTO monitoring.days VALUES (%s, %s, 1, 1, %s, '{}')",
                [version, day, json.dumps([{"title": f"Of {version}"}])],
            )
    verdict = cases.verdict()
    assert verdict == {"day": date(2026, 3, 2), "findings": [{"title": "Of 2"}]}


def test_alerts_per_hour() -> None:
    since = cases.queue()[0]["event_time"].replace(hour=0)
    assert cases.alerts_per_hour(since) == [
        {"time": "2026-03-02T12:00:00", "detector": "card_testing", "alerts": 1},
        {"time": "2026-03-02T12:00:00", "detector": "model", "alerts": 2},
    ]


def test_reports_list_the_payments() -> None:
    assert cases.reports()["payment_id"].to_pylist() == ["reported"]
