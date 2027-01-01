"""Measures of a trained model."""

import numpy as np
import pytest
from conftest import BANK, DAYS

from data_synthesizer.simulation import Simulation
from fraud_ml import train
from fraud_ml.costs import CostPolicy
from fraud_ml.history import pick


@pytest.fixture
def test_days(monkeypatch, rows):
    monkeypatch.setattr(train, "TEST", range(DAYS - 7, DAYS))
    return pick(rows, train.TEST)


def test_later_reports_find_more_of_the_same_alerts(test_days) -> None:
    alerts = test_days.is_fraud.copy()
    alerts[::20] = True
    found = train.against_reports(test_days, alerts)
    assert list(found) == ["1", "3", "7"]
    precision = [found[settled]["precision"] for settled in found]
    assert precision == sorted(precision)
    truth = (alerts & test_days.is_fraud).sum() / alerts.sum()
    assert 0 < precision[0] < precision[-1] < truth


def test_a_higher_review_cost_gives_fewer_alerts(test_days) -> None:
    probability = np.where(test_days.is_fraud, 0.3, 0.01)
    results = [train.at_review_cost(test_days, probability, cost) for cost in (1, 5, 50)]
    alerts = [result["alerts_per_day"] for result in results]
    assert alerts == sorted(alerts, reverse=True)
    assert all(0 <= result["euros_stopped"] <= 1 for result in results)


def test_the_levels_hold_every_payment_once(test_days) -> None:
    probability = np.where(test_days.is_fraud, 0.7, 0.001)
    probability[:10] = 0.05
    levels = train.by_level(test_days, probability, CostPolicy())
    assert sum(level["payments"] for level in levels.values()) == len(test_days)
    assert sum(level["fraud"] for level in levels.values()) == test_days.is_fraud.sum()
    assert levels["medium"]["payments"] == 10
    assert levels["high"]["payments"] == levels["high"]["fraud"]
    # At 0.1% only payments above 4,975 euros are worth a review of 5 euros.
    assert levels["low"]["alerts"] == (test_days.amount[probability == 0.001] > 4975).sum()
    assert levels["low"]["caught"] == levels["low"]["euros_saved"] == 0
    assert all(one["euros_for_reviews"] == 5 * one["alerts"] for one in levels.values())


def test_every_payment_is_counted_once_in_each_split(test_days) -> None:
    alerts = np.zeros(len(test_days), bool)
    schemes = train.by_scheme(test_days, alerts)
    assert sum(scheme["payments"] for scheme in schemes) == test_days.is_fraud.sum()
    assert {scheme["recall"] for scheme in schemes} == {0.0}
    for groups in (train.card_ages(test_days), train.places(Simulation(**BANK), test_days)):
        counted = train.false_alerts(groups, test_days, alerts)
        assert sum(group["payments"] for group in counted) == (~test_days.is_fraud).sum()
        assert {group["false_alert_rate"] for group in counted} == {0.0}
