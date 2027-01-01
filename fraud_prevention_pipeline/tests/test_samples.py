"""Replays the samples next to the pipelines through the blocks, in the order of the stream."""

import json
from pathlib import Path
from typing import Any

import pytest

from fraud_prevention_pipeline.blocks import block
from fraud_prevention_pipeline.features import FEATURES

PIPELINES = Path(__file__).resolve().parents[1] / "pipelines"
GOLDEN = Path(__file__).with_name("golden.json")


def sample(pipeline: str, name: str) -> list[Any]:
    path = PIPELINES / pipeline / "samples" / f"{name}.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_the_stream_computes_what_the_model_was_trained_with() -> None:
    """`fraud-ml train` wrote the features and the scores next to the scorecard."""
    golden = json.loads(GOLDEN.read_text())
    payments = sample("score_payments", "payments")
    scored = block("score_payments")(block("card_features")(payments, state={}))
    assert len(scored) == len(payments) == len(golden)
    for message in scored:
        payment = message["data"]
        expected = golden[payment["payment_id"]]
        assert {name: payment[name] for name in FEATURES} == {
            name: expected[name] for name in FEATURES
        }
        assert payment["fraud_probability"] == pytest.approx(
            expected["fraud_probability"], abs=2e-6
        )


def test_every_bad_message_is_refused_with_a_reason(contract) -> None:
    messages = sample("score_payments", "refused")
    state = {}
    results = block("card_features")(messages, state=state)
    refused = block("refused_payments")(results)
    assert block("score_payments")(results) == []
    assert state == {}
    refusals = [message["data"] for message in refused]
    assert len(refusals) == len(messages)
    for refusal in refusals:
        contract("refused-payment").validate(refusal)
    wanted = ["Not a JSON object"] * 3 + ["amount"] * 3 + ["event_time"] * 2 + ["latitude"]
    wanted += ["category", "merchant_id", "city", "city", "city", "device_id"]
    wanted += ["The key of the message"] * 2
    told = [refusal["reason"] for refusal in refusals]
    assert all(one.startswith(other) for one, other in zip(told, wanted, strict=True)), told


def test_a_report_keeps_what_the_database_stores(contract) -> None:
    messages = sample("store_reports", "reports")
    reports = block("check_reports")(messages)
    assert [set(report) for report in reports] == [
        {"payment_id", "card_id", "amount", "reported_at"}
    ] * len(messages)
    for report in reports:
        contract("fraud-report").validate(report)


def test_the_bot_is_the_only_device_with_alerts(contract) -> None:
    payments = sample("detect_card_testing", "devices")
    memory = {"state": {}, "timers": {}, "fired": {}, "watermark": None}  # as MageML replays them
    found = block("card_testing")(payments, **memory)
    alerts = [message["data"] for message in found]
    cards = {}
    for payment in payments:
        cards.setdefault(payment["device_id"], set()).add(payment["card_id"])
    bot = max(cards, key=lambda device: len(cards[device]))
    assert len(cards) > 10
    assert {alert["device_id"] for alert in alerts} == {bot}
    assert len(alerts) == sum(payment["device_id"] == bot for payment in payments)
    for alert in alerts:
        contract("fraud-alert").validate(alert)
