"""The pipelines of the case analysis on a small made-up bank, which comes from `conftest.py`."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pytest
from deltalake import DeltaTable, write_deltalake

from fraud_prevention_pipeline import second_opinion
from fraud_prevention_pipeline.blocks import block, load, run_pipeline
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.rules import holds, read

FIRST, LAST = pd.Timestamp("2026-02-16"), pd.Timestamp("2026-03-03")
SMALL = {"sample": 12_000}  # payments, which keeps the tests short


@pytest.fixture(scope="session")
def analysed(new_bank, tmp_path_factory) -> Path:
    """Sixteen days, of which the last one is not over, and one run of each pipeline."""
    folder = tmp_path_factory.mktemp("analysed")
    with pytest.MonkeyPatch.context() as patch:
        bank = new_bank(folder, "analysis_past", patch.setenv)
        bank.live(FIRST, LAST)
        waits = run_pipeline("describe_model", **SMALL)  # for the answers about the closed cases
        assert list(waits) == ["days_to_learn"]
        assert "save_forest" in run_pipeline("learn_usual", **SMALL)
        assert "suggest_rules" in run_pipeline("find_patterns", **SMALL)
        assert "save_cases" in run_pipeline("explain_cases")
        assert "save_facts" in run_pipeline("describe_model", **SMALL)
    return folder


@pytest.fixture
def bank(analysed, new_bank, tmp_path, monkeypatch):
    shutil.copytree(analysed / "lake", tmp_path / "lake")
    return new_bank(tmp_path, "analysis_now", monkeypatch.setenv, like="analysis_past")


def facts(bank, name: str) -> dict:
    [[content]] = bank.rows(f"SELECT content FROM analysis.facts WHERE name = '{name}'")
    return content


@pytest.mark.usefixtures("bank")
def test_nothing_runs_twice_for_the_same_day() -> None:
    for name in ("learn_usual", "find_patterns", "describe_model"):
        assert "payments_to_learn" not in run_pipeline(name, **SMALL), name
    assert "save_cases" not in run_pipeline("explain_cases")


def test_with_few_reports_only_the_forest_learns(bank) -> None:
    with bank.connect() as connection:
        connection.execute("DELETE FROM analysis.facts")
        connection.execute(
            "DELETE FROM fraud_reports WHERE payment_id NOT IN"
            " (SELECT payment_id FROM fraud_reports ORDER BY reported_at DESC LIMIT 49)"
        )
    assert "save_forest" in run_pipeline("learn_usual", **SMALL)
    for name in ("find_patterns", "describe_model"):
        assert list(run_pipeline(name, **SMALL)) == ["days_to_learn"], name


def test_the_analysis_goes_on_while_the_bank_changes(bank) -> None:
    """Cardholders pay large sums, thieves pay like cardholders, and half of them stay unknown.
    Some payments arrive twice.
    """

    def large_sums(paid: pd.DataFrame) -> pd.DataFrame:
        some = (paid.index % 20 == 0) & ~paid.stolen
        paid = paid.assign(times_usual_amount=paid.times_usual_amount.mask(some, 8))
        return pd.concat([paid, paid[~paid.stolen].head(500)])

    [before] = facts(bank, "rules_of_thumb")["rules"]
    assert before["text"] == "At least 8 times the usual amount"
    day = pd.Timedelta(days=1)
    bank.live(LAST + day, LAST + 8 * day, large_sums, quiet=1.0, lost=0.5)
    for name in ("learn_usual", "find_patterns", "explain_cases", "describe_model"):
        last = "save_cases" if name == "explain_cases" else "save_facts"
        assert last in run_pipeline(name, **SMALL), name
    now = facts(bank, "rules_of_thumb")
    assert (now["rules"], now["left_out"]) == ([], 1)


def test_payments_of_the_same_moment_have_a_fixed_order(bank) -> None:
    def in_whole_minutes(paid: pd.DataFrame) -> pd.DataFrame:
        return paid.assign(event_time=paid.event_time.dt.floor("min"))

    day = LAST + pd.Timedelta(days=1)
    bank.live(day, day, in_whole_minutes)
    days = pd.DataFrame({"day": [day], "payments": [4_000]})
    found = block("payments_to_learn", "data_loader")(days, sample=4_000)
    assert found.event_time.duplicated().sum() > 1_000
    ordered = found.sort_values(["event_time", "payment_id"], ignore_index=True)
    assert found.payment_id.equals(ordered.payment_id)


def test_every_alert_has_all_answers(bank) -> None:
    [[alerts]] = bank.rows("SELECT count(DISTINCT payment_id) FROM alerts")
    [[cases, versions, labels, patterns]] = bank.rows(
        "SELECT count(*), count(*) FILTER (WHERE cardinality(versions) = 8), count(unusual),"
        " count(pattern) FROM analysis.cases"
    )
    assert alerts == cases == versions > 300
    assert labels < cases  # the forest knows the last 14 days, and the bank has one more
    assert patterns > cases / 2
    for (answer,) in bank.rows("SELECT second_opinion FROM analysis.cases LIMIT 20"):
        log_odds = answer["base"] + sum(answer["points"].values())
        assert answer["probability"] == pytest.approx(1 / (1 + np.exp(-log_odds)), abs=5e-3)


def test_unusual_payments_have_rare_details(bank) -> None:
    labels = [one for (one,) in bank.rows("SELECT unusual FROM analysis.cases") if one]
    unusual = [one for one in labels if one["label"]]
    assert unusual
    assert all(one["rank"] > 0.99 for one in unusual)
    assert all(not one["reasons"] for one in labels if not one["label"])
    assert all(reason["rare"] <= 0.05 for one in unusual for reason in one["reasons"])


def test_a_forest_does_not_judge_the_payments_of_much_later_days(bank) -> None:
    """At the start the first one learns while the history still arrives."""

    def labels() -> dict:
        found = bank.rows("SELECT payment_id, event_time, unusual -> 'rank' FROM analysis.cases")
        return {payment: (time, rank) for payment, time, rank in found if rank is not None}

    def move(days: int) -> None:
        with bank.connect() as connection:
            connection.execute(
                "UPDATE analysis.forests SET first_day = first_day + %(days)s,"
                " last_day = last_day + %(days)s",
                {"days": days},
            )

    before = labels()
    with bank.connect() as connection:
        connection.execute("UPDATE analysis.cases SET unusual = NULL")
    move(-6)  # up to 24 February
    assert "save_cases" in run_pipeline("explain_cases")
    early = labels()
    assert f"{max(time for time, _ in early.values()):%d %B}" == "26 February"
    assert "save_cases" not in run_pipeline("explain_cases")
    move(6)
    later = run_pipeline("explain_cases")["alerts_to_explain"]
    assert len(later) == len(early | before) - len(early) > 100
    assert labels() == early | before


def test_similar_cases_are_closed_and_of_other_cards(bank) -> None:
    newest = LAST + pd.Timedelta(hours=28)
    rows = bank.rows(
        "SELECT a.card_id, c.similar_cases FROM analysis.cases AS c JOIN alerts AS a"
        " USING (payment_id)"
    )
    cards = dict(bank.rows("SELECT payment_id, card_id FROM alerts"))
    times = dict(bank.rows("SELECT payment_id, event_time FROM alerts"))
    reported = {one for (one,) in bank.rows("SELECT payment_id FROM fraud_reports")}
    for card, similar in rows:
        assert similar["count"] == 20
        closest = similar["closest"]
        distances = [one["distance"] for one in closest]
        assert distances == sorted(distances)
        for one in closest + similar["exception"]:
            assert cards[one["payment_id"]] != card
            assert one["is_fraud"] == (one["payment_id"] in reported)
            age = newest.tz_localize("UTC") - times[one["payment_id"]]
            assert age >= pd.Timedelta(days=7)
        [exception] = similar["exception"]
        assert exception["is_fraud"] != (similar["fraud"] >= 10)


def test_a_label_stays_when_the_case_is_compared_again(bank) -> None:
    def labels() -> dict:
        return dict(bank.rows("SELECT payment_id, unusual FROM analysis.cases"))

    before = labels()
    bank.live(LAST + pd.Timedelta(days=1), LAST + pd.Timedelta(days=1))
    run_pipeline("learn_usual", **SMALL)
    run_pipeline("find_patterns", **SMALL)
    assert len(run_pipeline("explain_cases")["alerts_to_explain"]) > 100
    after = labels()
    assert len(after) > len(before)
    assert all(after[one] == label for one, label in before.items() if label)
    [[compared]] = bank.rows(
        "SELECT count(DISTINCT compared_until) FROM analysis.cases"
        f" WHERE event_time > '{LAST - pd.Timedelta(days=4)}'"
    )
    assert compared == 1


@pytest.mark.parametrize("which", ["first", "last"])
def test_an_alert_of_the_rule_against_bots_gets_its_details_from_the_lake(bank, which) -> None:
    [[payment, time, card, values]] = bank.rows(
        "SELECT payment_id, event_time, card_id, evidence -> 'values' FROM alerts"
        f" ORDER BY event_time {'ASC' if which == 'first' else 'DESC'} LIMIT 1"
    )
    with bank.connect() as connection:
        connection.execute("DELETE FROM analysis.cases WHERE payment_id = %s", [payment])
        connection.execute(
            "UPDATE alerts SET detector = 'card_testing', evidence = %s WHERE payment_id = %s",
            [json.dumps({"cards": 4}), payment],
        )
    lake = bank.folder / "lake/scored_payments"
    arrived = duckdb.sql(f"FROM delta_scan('{lake}') WHERE payment_id = '{payment}'")
    write_deltalake(lake, arrived.to_arrow_table(), mode="append")  # It arrives once more.
    found = run_pipeline("explain_cases")["alerts_to_explain"]
    assert found[["payment_id", "event_time", "card_id"]].values.tolist() == [[payment, time, card]]
    [details] = found[list(FEATURES)].astype(object).replace(np.nan, None).to_dict("records")
    assert details == pytest.approx(values)
    assert "save_cases" not in run_pipeline("explain_cases")
    with bank.connect() as connection:
        connection.execute("DELETE FROM analysis.cases WHERE payment_id = %s", [payment])
    DeltaTable(lake).delete(f"event_date <= '{time.date()}'")
    assert "save_cases" not in run_pipeline("explain_cases")  # The lake has dropped its date.


def test_patterns_keep_their_numbers(bank) -> None:
    before = {one["number"]: one for one in facts(bank, "patterns")["groups"]}
    bank.live(LAST + pd.Timedelta(days=1), LAST + pd.Timedelta(days=1))
    run_pipeline("find_patterns", **SMALL)
    after = {one["number"]: one for one in facts(bank, "patterns")["groups"]}
    largest = max(before.values(), key=lambda one: one["payments"])
    moved = np.abs(np.subtract(after[largest["number"]]["center"], largest["center"]))
    assert moved.max() < 1


def test_a_group_counts_all_closed_alerts_that_resemble_it(bank) -> None:
    """The cases were compared with the same groups, one by one."""
    expected = bank.rows(
        "SELECT c.pattern, count(*), count(r.payment_id) FROM alerts AS a"
        " JOIN analysis.cases AS c USING (payment_id)"
        " LEFT JOIN fraud_reports AS r USING (payment_id)"
        " WHERE a.detector = 'model' AND c.pattern IS NOT NULL"
        " AND a.event_time < (SELECT max(event_time) FROM alerts) - interval '7 days'"
        " GROUP BY c.pattern ORDER BY c.pattern"
    )
    assert sum(alerts for _, alerts, _ in expected) > 100
    groups = sorted(facts(bank, "patterns")["groups"], key=lambda one: one["number"])
    counted = [(one["number"], one["closed_alerts"], one["closed_fraud"]) for one in groups]
    assert [one for one in counted if one[1]] == expected


def test_a_case_that_closed_before_the_patterns_knew_its_day_is_compared_again(bank) -> None:
    """At the start, six weeks of cases close before the first patterns or soon after them."""
    compared = "SELECT payment_id, pattern, compared_until FROM analysis.cases ORDER BY 1"
    before = bank.rows(compared)
    with bank.connect() as connection:
        changed = connection.execute(
            "UPDATE analysis.cases SET pattern = NULL, compared_until = CASE"
            " WHEN payment_id < '20260218' THEN NULL ELSE event_time::date - 2 END"
            " WHERE event_time < (SELECT max(event_time) FROM alerts) - interval '7 days'"
        ).rowcount
    assert len(run_pipeline("explain_cases")["alerts_to_explain"]) == changed > 100
    assert bank.rows(compared) == before
    assert "save_cases" not in run_pipeline("explain_cases")


def test_all_answers_can_be_renewed_without_losing_a_label(bank) -> None:
    """With the command in `docs/operations.md`, also for days that no forest knows any more."""
    rows = (
        "SELECT payment_id, unusual, second_opinion, versions, similar_cases, pattern,"
        " compared_until FROM analysis.cases ORDER BY 1"
    )
    before = bank.rows(rows)
    with bank.connect() as connection:
        connection.execute("UPDATE analysis.forests SET first_day = last_day")
        connection.execute("UPDATE analysis.cases SET second_opinion = '{}', versions = '{}'")
        connection.execute("UPDATE analysis.cases SET compared_until = NULL")
    assert len(run_pipeline("explain_cases")["alerts_to_explain"]) == len(before) > 300
    assert bank.rows(rows) == before
    assert "save_cases" not in run_pipeline("explain_cases")


def test_suggested_rules_find_the_loud_thefts(bank) -> None:
    rules = facts(bank, "rules")
    [first, *_] = rules["questions"]["review"]["rules"]
    found, tested = first["found"], first["tested"]
    assert found["fraud"] > 0.9 * found["payments"]
    assert tested["fraud"] > 0.9 * tested["payments"]
    paid = pd.concat([bank.payments_of(day, 40, 0.3) for day in pd.date_range(FIRST, LAST)])
    days = paid.event_time.dt.tz_localize(None) - pd.Timedelta(hours=4)
    rows = (days >= rules["tested_from"]) & (days < LAST)
    rule = read(first["conditions"])
    assert (
        holds(rule, {name: paid[name].to_numpy() for name in FEATURES})[rows].sum()
        == (tested["payments"])
    )


def test_the_track_record_counts_the_closed_alerts(bank) -> None:
    record = facts(bank, "track_record")
    [[alerts, fraud]] = bank.rows(
        "SELECT count(*), count(r.payment_id) FROM alerts AS a"
        " LEFT JOIN fraud_reports AS r USING (payment_id)"
        " WHERE a.event_time < (SELECT max(event_time) FROM alerts) - interval '7 days'"
    )
    assert (record["alerts"], record["fraud"]) == (alerts, fraud)
    high = next(one for one in record["level"] if one["level"] == "high")
    assert high["fraud"] > 0.9 * high["alerts"]


def test_the_track_record_waits_for_the_labels(bank) -> None:
    """Cases from before the first forest get their label with the next run."""
    before = facts(bank, "track_record")
    with bank.connect() as connection:
        connection.execute("DELETE FROM analysis.facts WHERE name = 'track_record'")
        connection.execute(
            "UPDATE analysis.cases SET unusual = NULL WHERE payment_id IN"
            " (SELECT payment_id FROM analysis.cases, analysis.forests"
            " WHERE event_time >= first_day ORDER BY event_time LIMIT 20)"
        )
    assert list(run_pipeline("describe_model", **SMALL)) == ["days_to_learn"]
    assert len(run_pipeline("explain_cases")["alerts_to_explain"]) == 20
    assert "save_facts" in run_pipeline("describe_model", **SMALL)
    assert facts(bank, "track_record") == before


def test_the_facts_describe_every_detail(bank) -> None:
    importance = facts(bank, "importance")["details"]
    for way in ("points", "lost", "shap", "change", "loss", "sage"):
        places = sorted(one["places"][way] for one in importance.values())
        assert places == list(range(1, len(FEATURES) + 1)), way
    effects = facts(bank, "effects")["details"]
    assert effects["country_days"]["scorecard"][0] > effects["country_days"]["scorecard"][-1]
    weeks = facts(bank, "results")["weeks"]
    assert [one["last_day"] for one in weeks] == ["2026-02-23", "2026-03-02"]
    usual = facts(bank, "usual")
    assert sum(usual["details"]["amount"]["fraud"]) == usual["fraud"]
    assert facts(bank, "unusual_payments")["day"] == "2026-03-02"
    assert facts(bank, "rules_of_thumb")["rules"]


def test_the_newest_decision_about_a_payment_counts(bank) -> None:
    days = pd.DataFrame({"day": pd.date_range(FIRST, LAST - pd.Timedelta(days=1))})
    results = block("weekly_results")
    before = results(days)
    with bank.connect() as connection:
        for decision, hour in (("fraud", 10), ("genuine", 11)):
            connection.cursor().executemany(
                "INSERT INTO reviews (payment_id, decision, analyst, decided_at)"
                " VALUES (%s, %s, 'Ana', %s)",
                [(f"20260301-{one}", decision, f"2026-03-03T{hour}:00Z") for one in range(50)],
            )
    assert results(days) == before


def test_the_effect_in_a_sum_is_the_mean_of_its_term(monkeypatch) -> None:
    """Half of the shops are new, so few payments lie in the middle of the first range."""

    class Sum:
        feature_names_ = FEATURES

        def predict(self, rows: dict, **_: object) -> np.ndarray:
            return term(rows["shop_days"]) + 0.1 * rows["payments_1h"]

        def get_feature_importance(self, rows: dict, **_: object) -> np.ndarray:
            return np.zeros((len(rows["amount"]), len(FEATURES) + 1))

    def term(days: np.ndarray) -> np.ndarray:
        return np.where(days == 0, 1.5, 1 / (1 + days))

    monkeypatch.setattr(second_opinion, "trees", Sum)
    monkeypatch.setattr(second_opinion, "table", dict)
    chance, number = np.random.default_rng(0), 5_000
    payments = pd.DataFrame(dict.fromkeys(FEATURES, 1.0), index=range(number)).assign(
        shop_days=np.where(chance.random(number) < 0.5, 0, chance.uniform(0, 14, number)),
        payments_1h=chance.integers(1, 9, number),
        channel="online",
        category="fuel",
        weight=chance.integers(1, 9, number),
        is_reported=False,
    )
    describe, _ = load("describe_effects", "transformer")
    found = describe(payments)["effects"]
    effects = {"shop_days": term(payments.shop_days), "payments_1h": 0.1 * payments.payments_1h}
    for name, effect in effects.items():
        bar = np.searchsorted(found["edges"][name], payments[name], side="right")
        mean = np.average(effect, weights=payments.weight)
        for number, shown in enumerate(found["details"][name]["second_opinion"]):
            rows = bar == number
            if shown is not None:
                expected = np.average(effect[rows], weights=payments.weight[rows]) - mean
                assert shown == pytest.approx(expected, abs=1e-3), (name, number)


def test_a_rule_of_thumb_that_no_longer_holds_is_left_out() -> None:
    """New devices get a high score on all days, and many payments in an hour only at first."""
    days = pd.DataFrame({"day": pd.date_range("2026-03-02", periods=8), "payments": 500})
    chance, number = np.random.default_rng(0), 500 * len(days)
    payments = pd.DataFrame(dict.fromkeys(FEATURES, 1.0), index=range(number)).assign(
        day=days.day.repeat(500).to_numpy(),
        channel="online",
        device_days=np.where(chance.random(number) < 0.05, 0.0, 20.0),
        payments_1h=np.where(chance.random(number) < 0.05, 5, 1),
        weight=1.0,
        is_reported=False,
    )
    at_first = (payments.payments_1h == 5) & (payments.day < days.day[4])
    is_high = (payments.device_days == 0) | at_first
    payments["fraud_probability"] = np.where(is_high, 0.9, 0.01)
    found = block("find_rules_of_thumb")(days, payments)["rules_of_thumb"]
    [rule] = found["rules"]
    assert rule["text"] == "New device"
    assert rule["high"] == rule["payments"] == found["high"]
    assert (found["covered"], found["left_out"]) == (1, 1)
