"""What the pages ask for, against the rows that the pipelines wrote and against plain counts."""

from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

import duckdb
import pytest
from conftest import PAYMENTS, settings_for
from deltalake import write_deltalake
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb

from case_desk.app import FACTS, PAGES, create_app
from fraud_prevention_pipeline.explanations import THEME, THEMES
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.risk import level
from web_kit.testing import connect

pytestmark = pytest.mark.postgres

ANALYST = "Ana"
RULE = [
    {"feature": "times_usual_amount", "sign": ">=", "value": 4},
    {"feature": "device_days", "sign": "<", "value": 1},
]


def step(client: TestClient, payment_id: str, kind: str, **content) -> list[dict]:
    body = {"payment_id": payment_id, "analyst": ANALYST, "content": {"kind": kind, **content}}
    answer = client.post("/api/steps", json=body)
    assert answer.status_code == 201, answer.text
    return answer.json()


def decide(client: TestClient, payment_id: str, decision: str = "genuine") -> None:
    step(client, payment_id, "decision", decision=decision, seconds=40)


def a_case(client: TestClient, level: str = "medium") -> dict:
    """An open case of a level with all its answers."""
    queue = client.get("/api/queue").json()["cases"]
    chosen = next(one["payment_id"] for one in queue if one["level"] == level and one["second"])
    return client.get(f"/api/cases/{chosen}").json()


# --- The queue ---


def test_the_queue_has_every_open_case(client, content) -> None:
    queue = client.get("/api/queue").json()
    newest = max(datetime.fromisoformat(one["event_time"]) for one in content["alerts"])
    reported = {one["payment_id"] for one in content["fraud_reports"]}
    open_cases = {
        one["payment_id"]
        for one in content["alerts"]
        if datetime.fromisoformat(one["event_time"]) > newest - timedelta(days=7)
    } - reported
    assert {one["payment_id"] for one in queue["cases"]} == open_cases
    assert queue["counts"]["all"] == len(open_cases)


def test_the_queue_begins_with_the_high_risk(client) -> None:
    queue = client.get("/api/queue").json()
    assert [one["level"] for one in queue["groups"]] == ["high", "medium", "low"]
    for group in queue["groups"]:
        losses = [one["expected_loss"] for one in queue["cases"] if one["level"] == group["level"]]
        assert losses == sorted(losses, reverse=True)
        assert (group["cases"], group["loss"]) == (len(losses), pytest.approx(sum(losses)))
    for order, name in (
        ("risk", "probability"),
        ("loss", "expected_loss"),
        ("newest", "event_time"),
    ):
        answer = client.get("/api/queue", params={"order": order}).json()
        values = [one[name] for one in answer["cases"]]
        assert values == sorted(values, reverse=True)
        assert answer["counts"] == queue["counts"]
    assert client.get("/api/queue", params={"order": "color"}).status_code == 422


def test_a_filter_keeps_what_its_count_says(client) -> None:
    counts = client.get("/api/queue").json()["counts"]
    for name, count in counts.items():
        cases = client.get("/api/queue", params={"only": name}).json()["cases"]
        assert len(cases) == count
    assert counts["high"] + counts["medium"] + counts["low"] == counts["all"]


def test_a_case_in_the_queue_says_what_stands_out(client, alerts) -> None:
    queue = client.get("/api/queue").json()["cases"]
    assert any(one["unusual"] for one in queue)
    assert any(one["second"] not in (None, one["level"]) for one in queue)
    for one in queue:
        assert one["level"] == level(one["probability"]).name
        if one["payment_id"] in alerts:
            points = alerts[one["payment_id"]]["evidence"]["points"]
            strongest = max(THEMES, key=lambda theme: sum(points[name] for name in THEMES[theme]))
            assert one["themes"][0] == strongest


def test_a_decision_takes_a_case_out_of_the_queue(client, database) -> None:
    before = client.get("/api/queue").json()
    chosen = before["cases"][3]["payment_id"]
    decide(client, chosen)
    after = client.get("/api/queue").json()
    assert after["counts"]["all"] == before["counts"]["all"] - 1
    assert chosen not in {one["payment_id"] for one in after["cases"]}
    [decided] = client.get("/api/decided").json()
    assert (decided["payment_id"], decided["decision"]) == (chosen, "genuine")
    with connect(database) as connection:
        rows = connection.execute("SELECT payment_id, decision, analyst FROM reviews").fetchall()
    assert rows == [(chosen, "genuine", ANALYST)], "The dashboard reads decisions from this table"


def test_the_last_decision_counts(client) -> None:
    chosen = client.get("/api/queue").json()["cases"][0]["payment_id"]
    decide(client, chosen, "genuine")
    decide(client, chosen, "fraud")
    [decided] = client.get("/api/decided").json()
    assert decided["decision"] == "fraud"
    case = client.get(f"/api/cases/{chosen}").json()
    assert case["outcome"]["decision"] == "fraud"
    assert not case["is_open"]


def test_a_decision_without_an_alert_is_listed(client) -> None:
    """The specialists also show payments that have no alert, and an analyst may decide them."""
    [chosen, *_] = client.get("/api/facts/unusual_payments").json()["content"]["shown"]
    decide(client, chosen["payment_id"], "fraud")
    [decided] = client.get("/api/decided").json()
    assert (decided["payment_id"], decided["decision"]) == (chosen["payment_id"], "fraud")
    assert decided["probability"] == pytest.approx(chosen["probability"], abs=1e-6)
    assert decided["level"] == level(chosen["probability"]).name


def test_a_decision_leaves_the_list_when_its_case_is_gone(
    client, content, alerts, database, tmp_path
) -> None:
    """Only the alerts of the scorecard carry the details that the page of a case needs."""
    of_the_rule = next(
        one["payment_id"] for one in content["alerts"] if one["payment_id"] not in alerts
    )
    of_the_model = next(iter(alerts))
    for chosen in (of_the_rule, of_the_model):
        decide(client, chosen)
    listed = {one["payment_id"] for one in client.get("/api/decided").json()}
    assert listed == {of_the_rule, of_the_model}
    kept = duckdb.sql(
        f"FROM {PAYMENTS} WHERE payment_id NOT IN ('{of_the_rule}', '{of_the_model}')"
    )
    write_deltalake(tmp_path / "scored_payments", kept, partition_by=["event_date"])
    with TestClient(create_app(settings_for(database, tmp_path))) as later:
        [decided] = later.get("/api/decided").json()
        assert decided["payment_id"] == of_the_model
        assert later.get(f"/api/cases/{of_the_model}").status_code == 200
        answer = later.get(f"/api/cases/{of_the_rule}")
        assert answer.status_code == 404
        [(first,)] = kept.aggregate("min(event_date)::DATE").fetchall()
        since = f"{first.day} {first:%B}"
        assert answer.json()["detail"] == f"No payment since {since} is called {of_the_rule}"


def test_a_report_closes_a_case(client, database) -> None:
    chosen = client.get("/api/queue").json()["cases"][0]
    with connect(database) as connection:
        connection.execute(
            "INSERT INTO fraud_reports (payment_id, card_id, amount, reported_at)"
            " VALUES (%(payment_id)s, %(card_id)s, %(amount)s, %(event_time)s)",
            chosen,
        )
    queue = client.get("/api/queue").json()["cases"]
    assert chosen["payment_id"] not in {one["payment_id"] for one in queue}


def test_a_case_that_waits_for_somebody_stays_in_the_queue(client) -> None:
    chosen = client.get("/api/queue").json()["cases"][2]["payment_id"]

    def state() -> tuple[str | None, str | None]:
        rows = client.get("/api/queue").json()["cases"]
        row = next(one for one in rows if one["payment_id"] == chosen)
        return row["state"], row["state_of"]

    assert state() == (None, None)
    step(client, chosen, "state", state="asked", note="Called, no answer")
    assert state() == ("asked", ANALYST)
    step(client, chosen, "state", state="open")
    assert state() == ("open", ANALYST)


# --- A case ---


def test_the_points_add_up_to_the_score(client, alerts) -> None:
    for payment_id, alert in alerts.items():
        case = client.get(f"/api/cases/{payment_id}").json()
        score = case["score"]
        assert score["probability"] == alert["fraud_probability"]
        whole = 100 * score["probability"] - score["base"]
        assert [one["feature"] for one in case["details"]] == list(THEME)
        for parts in (case["details"], case["themes"]):
            assert sum(one["points"] for one in parts) == pytest.approx(whole, abs=1e-6)
        steps = [score["base"], *(one["to"] for one in case["themes"])]
        assert [one["from"] for one in case["themes"]] == pytest.approx(steps[:-1])
        assert steps[-1] == pytest.approx(100 * score["probability"])


def test_a_detail_says_what_to_compare_it_with(client, alerts) -> None:
    seen = {"shop": 0, "online": 0}
    for payment_id in alerts:
        case = client.get(f"/api/cases/{payment_id}").json()
        usual = {one["feature"]: one["usual"] for one in case["details"]}
        assert usual["amount"].endswith("for this card")
        assert usual["channel"].endswith("of payments")
        # A payment in a shop has no device, which many others have in common with it.
        device = next(one["value"] for one in case["details"] if one["feature"] == "device_days")
        assert usual["device_days"].endswith("of payments") == (device is None)
        seen["shop" if device is None else "online"] += 1
    assert min(seen.values()) > 0, seen


def test_a_case_has_the_answers_of_all_models(client, content) -> None:
    stored = {one["payment_id"]: one for one in content["analysis.cases"]}
    case = a_case(client)
    row = stored[case["payment"]["payment_id"]]
    assert case["second"]["probability"] == row["second_opinion"]["probability"]
    assert case["versions"] == pytest.approx(row["versions"])
    assert case["unusual"]["label"] == row["unusual"]["label"]
    assert case["similar"]["count"] == row["similar_cases"]["count"] == 20
    low, high = case["similar"]["range"]
    assert 0 <= low <= case["similar"]["fraud"] / 20 <= high <= 1
    assert {"level", "second_opinion", "versions"} <= set(case["record"])


def test_a_case_says_how_the_alerts_of_its_pattern_ended(client, content) -> None:
    facts = {one["name"]: one["content"] for one in content["analysis.facts"]}
    groups = {one["number"]: one for one in facts["patterns"]["groups"]}
    shown = 0
    for row in content["analysis.cases"]:
        case = client.get(f"/api/cases/{row['payment_id']}").json()
        assert case["compared_until"] == row["compared_until"] is not None
        if row["pattern"] is None:
            assert case["pattern"] is None
            continue
        group, record = groups[row["pattern"]], case["pattern"]["record"]
        assert case["pattern"]["name"] == group["name"]
        assert record["alerts"] == group["closed_alerts"]
        assert record["fraud"] == group["closed_fraud"]
        low, high = record["range"]
        assert 0 < low < record["fraud"] / record["alerts"] < high < 1
        shown += 1
    assert shown > 50


def test_similar_cases_are_closed_and_say_where_they_differ(client) -> None:
    similar = a_case(client)["similar"]
    assert similar["closest"]
    for one in similar["closest"]:
        assert all(each["here"] != each["there"] for each in one["differs"])
        assert one["is_fraud"] == (one["told_by"] is not None) or not one["is_fraud"]


def test_without_the_case_analysis_a_case_still_has_its_score_and_reasons(client, database) -> None:
    complete = a_case(client)
    with connect(database) as connection:
        connection.execute("DROP SCHEMA analysis CASCADE")
    case = client.get(f"/api/cases/{complete['payment']['payment_id']}").json()
    for name in ("unusual", "second", "similar", "pattern", "thumb"):
        assert case[name] is None
    assert case["record"] == {}
    assert case["score"] == complete["score"]
    assert case["versions"] == pytest.approx(complete["versions"], abs=1e-3)
    points = [[one["points"] for one in each["details"]] for each in (case, complete)]
    assert points[0] == points[1]
    assert client.get("/api/queue").json()["cases"][0]["second"] is None


def test_a_case_without_an_answer_yet_gets_its_label_from_the_newest_forest(
    client, database
) -> None:
    before = a_case(client)
    payment_id = before["payment"]["payment_id"]
    with connect(database) as connection:
        connection.execute("DELETE FROM analysis.cases WHERE payment_id = %s", [payment_id])
    case = client.get(f"/api/cases/{payment_id}").json()
    assert case["second"] is None
    assert case["similar"] is None
    assert case["unusual"]["label"] in (True, False)
    assert case["unusual"]["rank"] == pytest.approx(before["unusual"]["rank"], abs=0.01)


def test_a_forest_of_other_days_gives_no_label(client, database) -> None:
    payment_id = a_case(client)["payment"]["payment_id"]
    with connect(database) as connection:
        connection.execute("DELETE FROM analysis.cases WHERE payment_id = %s", [payment_id])
        connection.execute("UPDATE analysis.forests SET last_day = last_day - 20")
    assert client.get(f"/api/cases/{payment_id}").json()["unusual"] is None


def test_an_alert_of_the_rule_for_bots_gets_its_details_from_the_lake(client, alerts) -> None:
    queue = client.get("/api/queue").json()["cases"]
    only_bots = [one["payment_id"] for one in queue if one["detectors"] == ["card_testing"]]
    assert only_bots
    case = client.get(f"/api/cases/{only_bots[0]}").json()
    assert only_bots[0] not in alerts
    assert case["bots"]["cards"] >= 3
    assert len(case["details"]) == len(FEATURES)
    whole = 100 * case["score"]["probability"] - case["score"]["base"]
    assert sum(one["points"] for one in case["details"]) == pytest.approx(whole, abs=1e-6)


def test_a_payment_without_an_alert_can_be_opened(client) -> None:
    shown = client.get("/api/facts/unusual_payments").json()["content"]["shown"]
    for one in shown:
        case = client.get(f"/api/cases/{one['payment_id']}").json()
        assert case["score"]["probability"] == pytest.approx(one["probability"], abs=1e-6)
        assert case["unusual"]["label"]
        assert case["detectors"] == []
        assert not case["is_open"]


def test_an_unknown_payment_has_no_case(client) -> None:
    for address in ("/api/cases/0000000000000000", "/api/cases/0000000000000000/around"):
        answer = client.get(address)
        assert answer.status_code == 404
        assert "0000000000000000" in answer.json()["detail"]
    assert client.get("/api/cases/' OR 1=1").status_code == 422


def test_without_news_the_answer_is_empty(client) -> None:
    chosen = client.get("/api/queue").json()["cases"][0]["payment_id"]
    for address in ("/api/queue", f"/api/cases/{chosen}", "/api/facts/sample", "/api/model"):
        first = client.get(address)
        again = client.get(address, headers={"If-None-Match": first.headers["ETag"]})
        assert (again.status_code, again.content) == (304, b"")


def test_an_alert_of_an_older_scorecard_asks_the_one_in_use(client, database) -> None:
    """The case keeps the score of its alert, and every question starts from the newer one."""
    chosen = a_case(client, "medium")["payment"]["payment_id"]
    with connect(database) as connection:
        connection.execute(
            "UPDATE alerts SET model_version = '1.9.0', fraud_probability = 0.9"
            " WHERE payment_id = %s",
            [chosen],
        )
    case = client.get(f"/api/cases/{chosen}").json()
    assert (case["score"]["level"], case["score"]["now"]["level"]) == ("high", "medium")
    assert not case["score"]["is_current"]
    assert case["next_level"] == case["changes"]["target"] == "low"


def test_a_name_that_nobody_knows_has_a_case_like_any_other(client, database) -> None:
    chosen = a_case(client, "high")["payment"]["payment_id"]
    with connect(database) as connection:
        connection.execute(
            "UPDATE alerts SET category = 'gas', channel = 'fax', evidence = evidence"
            " || jsonb_build_object('values', evidence -> 'values' || %s) WHERE payment_id = %s",
            [Jsonb({"category": "gas", "channel": "fax"}), chosen],
        )
    case = client.get(f"/api/cases/{chosen}").json()
    values = case["values"]
    assert (values["category"], values["channel"]) == ("gas", "fax")
    assert next(one["text"] for one in case["details"] if one["feature"] == "category") == "gas"
    for question, body in {
        "whatif": {"changes": {"amount": 20}},
        "whatif/curves": {},
        "whatif/changes": {"target": case["next_level"]},
        "whatif/map": {"across": "channel", "up": "category"},
    }.items():
        answer = client.post(f"/api/{question}", json={"values": values, **body})
        assert answer.is_success, answer.text
    assert answer.json()["own"] == [None, None]


# --- Around a payment ---


def test_a_case_has_the_history_of_its_card_and_its_connections(client) -> None:
    queue = client.get("/api/queue").json()["cases"]
    [chosen, *_] = [one["payment_id"] for one in queue if "card_testing" in one["detectors"]]
    payment = client.get(f"/api/cases/{chosen}").json()["payment"]
    around = client.get(f"/api/cases/{chosen}/around").json()
    times = [one["event_time"] for one in around["card"]]
    assert times == sorted(times)
    assert {one["card_id"] for one in around["card"]} == {payment["card_id"]}
    assert chosen in {one["payment_id"] for one in around["card"]}
    assert around["device"]["payments"], "A bot uses several cards with one device"
    for one in around["device"]["newest"]:
        assert one["device_id"] == payment["device_id"]
        assert one["card_id"] != payment["card_id"]
    for one in around["shop"]["newest"]:
        assert one["merchant_id"] == payment["merchant_id"]
        assert one["card_id"] != payment["card_id"]
    [(device, shop, alerts)] = duckdb.sql(
        f"""
        WITH others AS (SELECT * FROM {PAYMENTS} WHERE card_id <> $card_id),
        near AS (
            SELECT * FROM others WHERE merchant_id = $merchant_id
                AND abs(epoch(event_time - $event_time::TIMESTAMPTZ)) <= 86_400
        )
        SELECT (SELECT count(*) FROM others WHERE device_id = $device_id),
            count(*), count(*) FILTER (is_alert) FROM near
        """,
        params={
            name: payment[name] for name in ("card_id", "merchant_id", "event_time", "device_id")
        },
    ).fetchall()
    assert around["device"]["payments"] == device
    assert (around["shop"]["payments"], around["shop"]["alerts"]) == (shop, alerts)
    for one in around["card"] + around["device"]["newest"] + around["shop"]["newest"]:
        assert one["level"] == level(one["probability"]).name
        assert one["outcome"] in (None, "reported", "fraud", "genuine", "alert")


@pytest.mark.parametrize("name", ["payment_id", "card_id", "merchant_id", "device_id"])
def test_a_payment_is_found_by_each_of_its_numbers(client, name: str) -> None:
    payments = [
        client.get(f"/api/cases/{one['payment_id']}").json()["payment"]
        for one in client.get("/api/queue").json()["cases"]
    ]
    number = next(one[name] for one in payments if one["device_id"])
    found = client.get("/api/search", params={"q": f" {number} "}).json()
    assert found
    assert {one[name] for one in found} == {number}
    assert client.get("/api/search", params={"q": "nothing"}).json() == []
    assert client.get("/api/search", params={"q": ""}).status_code == 422


def test_the_scores_of_the_week_count_every_payment(client) -> None:
    [(payments,)] = duckdb.sql(
        f"SELECT count(*) FROM {PAYMENTS}"
        f" WHERE event_time > (SELECT max(event_time) FROM {PAYMENTS}) - INTERVAL 7 DAY"
    ).fetchall()
    assert sum(client.get("/api/scores").json()["payments"]) == payments


# --- What if ---


def test_a_question_goes_from_the_page_to_the_models_and_back(client) -> None:
    case = a_case(client, "high")
    values = case["values"]
    answer = client.post("/api/whatif", json={"values": values, "changes": {"amount": 20}}).json()
    assert answer["was"] == pytest.approx(case["score"]["probability"], abs=1e-3)
    assert answer["seen"] in ("often", "sometimes", "rarely")
    curves = client.post("/api/whatif/curves", json={"values": values}).json()
    assert set(curves["details"]) == set(FEATURES)
    wish = {"values": values, "target": "medium", "most": 3, "locked": ["amount"]}
    options = client.post("/api/whatif/changes", json=wish).json()["options"]
    assert all(change["feature"] != "amount" for option in options for change in option["changes"])
    grid = client.post(
        "/api/whatif/map", json={"values": values, "across": "amount", "up": "shop_days"}
    ).json()
    assert len(grid["probability"]) == len(grid["up"])
    assert len(grid["probability"][0]) == len(grid["across"])


@pytest.mark.parametrize(
    ("address", "wrong", "message"),
    [
        ("whatif", {"changes": {}}, "at least 1"),
        ("whatif", {"changes": {"color": 3}}, "Input should be"),
        ("whatif", {"changes": {"amount": "much"}}, "Amount must be a number"),
        ("whatif", {"changes": {"amount": -1}}, "Amount cannot be -1"),
        ("whatif", {"changes": {"amount": None}}, "Amount cannot be missing"),
        ("whatif", {"changes": {"channel": "post"}}, "must be one of"),
        ("whatif/changes", {"target": "zero"}, "Input should be"),
        ("whatif/changes", {"target": "low", "most": 9}, "less than or equal to 3"),
        ("whatif/map", {"across": "amount", "up": "amount"}, "two different details"),
    ],
)
def test_a_wrong_question_gets_a_sentence(client, address: str, wrong: dict, message: str) -> None:
    answer = client.post(f"/api/{address}", json={"values": a_case(client)["values"], **wrong})
    assert answer.status_code == 422
    assert message in answer.text


def test_a_question_needs_every_detail(client) -> None:
    values = a_case(client)["values"]
    del values["channel"]
    answer = client.post("/api/whatif", json={"values": values, "changes": {"amount": 1}})
    assert answer.status_code == 422
    assert "17 details" in answer.json()["detail"]


# --- What analysts do ---


def test_the_steps_of_a_case_stay_in_order(client) -> None:
    chosen = a_case(client)["payment"]["payment_id"]
    step(client, chosen, "check", feature="amount", done=True)
    step(client, chosen, "scenario", name="A small one", changes={"amount": 5})
    steps = step(
        client, chosen, "decision", decision="fraud", note="Called", seconds=61.5, opened=["whatif"]
    )
    assert [one["kind"] for one in steps] == ["check", "scenario", "decision"]
    scenario, decision = steps[1]["content"], steps[2]["content"]
    assert 0 < scenario["probability"] < 1
    assert decision["opened"] == ["whatif"]
    # Later somebody can read what the page had said at this moment.
    case = client.get(f"/api/cases/{chosen}").json()
    assert [one["content"] for one in case["steps"]] == [one["content"] for one in steps]
    assert decision["score"]["probability"] == case["score"]["probability"]
    assert decision["score"]["second"] == case["second"]["probability"]
    assert set(decision["score"]["points"]) == set(FEATURES)


@pytest.mark.parametrize(
    "wrong",
    [
        {"analyst": "  "},
        {"payment_id": "no such number!"},
        {"content": {"kind": "decision", "decision": "maybe", "seconds": 1}},
        {"content": {"kind": "decision", "decision": "fraud", "seconds": -1}},
        {"content": {"kind": "poem"}},
        {"content": {"kind": "check", "feature": "amount", "done": True, "more": 1}},
    ],
)
def test_a_wrong_step_is_not_kept(client, wrong: dict) -> None:
    chosen = a_case(client)["payment"]["payment_id"]
    body = {
        "payment_id": chosen,
        "analyst": ANALYST,
        "content": {"kind": "check", "feature": "amount", "done": True},
    }
    assert client.post("/api/steps", json=body | wrong).status_code == 422
    assert client.get(f"/api/cases/{chosen}").json()["steps"] == []


def test_a_decision_about_an_unknown_payment_is_refused(client) -> None:
    content = {"kind": "decision", "decision": "fraud", "seconds": 1}
    body = {"payment_id": "0000000000000000", "analyst": ANALYST, "content": content}
    assert client.post("/api/steps", json=body).status_code == 404


def test_feedback_counts_the_last_answer_of_each_analyst(client) -> None:
    first, second, *_ = [one["payment_id"] for one in client.get("/api/queue").json()["cases"]]
    step(client, first, "feedback", answer="helpful")
    step(client, first, "feedback", answer="wrong", features=["amount", "channel"])
    step(client, second, "feedback", answer="wrong", features=["amount"])
    decide(client, first, "fraud")
    found = client.get("/api/feedback").json()
    assert found["answers"] == [{"answer": "wrong", "cases": 2}]
    assert found["doubted"] == [
        {"feature": "amount", "cases": 2},
        {"feature": "channel", "cases": 1},
    ]
    assert found["decisions"] == {"cases": 1, "fraud": 1, "seconds": 40, "as_the_score": 1}


# --- Patterns and rules ---


def test_every_fact_names_its_days(client) -> None:
    for name in FACTS:
        fact = client.get(f"/api/facts/{name}").json()
        assert fact["first_day"] < fact["last_day"] == "2026-03-01"
        assert fact["content"]
    assert client.get("/api/facts/secrets").status_code == 404


def test_the_test_of_a_rule_agrees_with_a_plain_count(client, content) -> None:
    result = client.post("/api/rules/test", json={"conditions": RULE}).json()
    reported = [one["payment_id"] for one in content["fraud_reports"]]
    [(payments, fraud, closed)] = duckdb.sql(
        f"""
        SELECT count(*), count(*) FILTER (list_contains($reported, payment_id)),
            count(*) FILTER (event_time < $closed::TIMESTAMPTZ)
        FROM {PAYMENTS} WHERE times_usual_amount >= 4 AND device_days < 1
        """,
        params={"reported": reported, "closed": result["closed_before"]},
    ).fetchall()
    assert payments > fraud > 0
    assert sum(day["payments"] for day in result["days"]) == payments
    assert sum(day["fraud"] for day in result["days"]) == fraud
    assert sum(day["payments"] for day in result["days"] if day["is_closed"]) == closed
    assert (
        result["text"] == "At least 4 times the usual amount and device known for less than 1 day"
    )
    for one in result["examples"]:
        assert one["is_fraud"] == (one["payment_id"] in reported)


def test_a_rule_has_a_result_for_every_day(client) -> None:
    """A day on which the rule finds nothing counts for the number of reviews a day."""
    rare = [{"feature": "amount", "sign": ">=", "value": 2_000}]
    result = client.post("/api/rules/test", json={"conditions": rare}).json()
    days = duckdb.sql(
        f"SELECT DISTINCT (event_time - INTERVAL 4 HOUR)::DATE AS day FROM {PAYMENTS}"
        f" WHERE day >= (SELECT min(event_date)::DATE FROM {PAYMENTS}) ORDER BY day"
    ).fetchall()
    assert sorted({one["day"] for one in result["days"]}) == [f"{day}" for (day,) in days]
    quiet = [one for one in result["days"] if not one["payments"]]
    assert quiet
    assert not any(one["fraud"] or one["amount"] or one["new_payments"] for one in quiet)
    assert {one["is_closed"] for one in quiet} <= {True, False}


def test_a_rule_is_proposed_and_withdrawn(client) -> None:
    proposal = {"conditions": RULE, "analyst": ANALYST, "note": "For the night shift"}
    number = client.post("/api/rules", json=proposal).json()["rule_id"]
    [rule] = client.get("/api/rules").json()
    assert (rule["rule_id"], rule["note"], rule["analyst"]) == (
        number,
        "For the night shift",
        ANALYST,
    )
    assert rule["tested"]["days"], "The result of its test stays with a rule"
    assert client.delete(f"/api/rules/{number}").status_code == 204
    assert client.get("/api/rules").json() == []
    assert client.delete(f"/api/rules/{number}").status_code == 404


@pytest.mark.parametrize(
    "conditions",
    [
        [],
        [{"feature": "amount"}],
        [{"feature": "color", "sign": ">=", "value": 1}],
        [{"feature": "amount", "sign": ">= 0 OR 1 =", "value": 1}],
        [{"feature": "amount", "sign": ">=", "value": "1; DROP TABLE alerts"}],
        [{"feature": "channel", "sign": "=", "value": "post"}],
    ],
)
def test_a_wrong_rule_gets_a_sentence(client, conditions: list) -> None:
    answer = client.post("/api/rules/test", json={"conditions": conditions})
    assert answer.status_code == 422
    assert answer.json()["detail"]


# --- The model ---


def test_the_model_comes_with_its_tests_and_its_last_verdict(client, database) -> None:
    model = client.get("/api/model").json()
    assert (model["details"], len(model["pairs"])) == (17, 8)
    assert 0 < model["tested_on"]["precision"] < model["tested_on"]["recall"] < 1
    assert model["verdict"]["day"] == "2026-03-01"
    assert len(model["verdict"]["inputs"]) == len(FEATURES)
    with connect(database) as connection:
        connection.execute("DROP SCHEMA monitoring CASCADE")
    assert client.get("/api/model").json()["verdict"] is None


# --- Practice ---


def test_practice_never_sends_what_the_page_hides(client) -> None:
    case = client.get("/api/practice/case", params={"analyst": ANALYST, "shown": "facts"})
    hidden = ("points", "log_odds", "score", "probability", "level", "outcome", "theme", "loss")
    assert not [name for name in hidden if f'"{name}' in case.text]
    case = client.get("/api/practice/case", params={"analyst": ANALYST, "shown": "score"})
    assert case.json()["score"]["probability"] > 0
    assert not [name for name in ("points", "log_odds", "themes") if f'"{name}' in case.text]
    case = client.get("/api/practice/case", params={"analyst": ANALYST, "shown": "reasons"}).json()
    assert len(case["themes"]) == len(THEMES)
    assert "outcome" not in case


def test_practice_offers_each_closed_case_once_and_counts_the_answers(client, content) -> None:
    reported = {one["payment_id"] for one in content["fraud_reports"]}
    newest = max(one["event_time"] for one in content["alerts"])
    ends = datetime.fromisoformat(newest) - timedelta(days=7)
    closed = {
        one["payment_id"]
        for one in content["alerts"]
        if one["detector"] == "model" and datetime.fromisoformat(one["event_time"]) < ends
    }
    seen, kinds, missed = set(), Counter(), 0
    while True:
        answer = client.get("/api/practice/case", params={"analyst": ANALYST})
        if answer.status_code == 404:
            break
        payment_id, shown = answer.json()["payment"]["payment_id"], answer.json()["shown"]
        told = client.post(
            "/api/practice",
            json={
                "payment_id": payment_id,
                "analyst": ANALYST,
                "shown": shown,
                "decision": "genuine",
                "seconds": 3,
            },
        ).json()
        assert told["was_fraud"] == (payment_id in reported)
        assert payment_id not in seen
        seen.add(payment_id)
        kinds[shown] += 1
        missed += told["was_fraud"]
    assert seen == closed
    results = client.get("/api/practice", params={"analyst": ANALYST}).json()
    assert {one["shown"]: one["cases"] for one in results} == kinds
    assert sum(one["missed"] for one in results) == missed
    assert sum(one["is_right"] for one in results) == len(closed) - missed
    assert client.get("/api/practice", params={"analyst": "Ben"}).json() == []


def test_only_the_first_answer_about_a_case_counts(client) -> None:
    """After it, the page shows what the cardholder said."""
    chosen = client.get("/api/practice/case", params={"analyst": ANALYST}).json()
    answer = {"payment_id": chosen["payment"]["payment_id"], "shown": chosen["shown"]}
    for decision in ("fraud", "genuine"):
        told = client.post(
            "/api/practice",
            json={**answer, "analyst": ANALYST, "decision": decision, "seconds": 3},
        ).json()
        assert told["decision"] == "fraud"
    [result] = client.get("/api/practice", params={"analyst": ANALYST}).json()
    assert result["cases"] == 1


# --- The first minute, and a day on which something is missing ---


def test_a_new_system_has_nothing_to_show_yet(new_system) -> None:
    with TestClient(create_app(new_system)) as client:
        queue = client.get("/api/queue").json()
        assert (queue["cases"], queue["groups"], queue["now"]) == ([], [], None)
        assert set(queue["counts"].values()) == {0}
        assert client.get("/api/decided").json() == []
        assert client.get("/api/model").json()["verdict"] is None
        for name in FACTS:
            assert client.get(f"/api/facts/{name}").json()["content"] is None
        assert client.get("/api/cases/0000000000000000").status_code == 404
        assert client.get("/api/practice/case", params={"analyst": ANALYST}).status_code == 404
        for answer in (
            client.get("/api/scores"),
            client.get("/api/search", params={"q": "card-00012"}),
            client.post("/api/rules/test", json={"conditions": RULE}),
        ):
            assert answer.status_code == 503
            assert "No payment has a score yet" in answer.json()["detail"]


def test_without_a_lake_the_alerts_still_have_their_cases(database, tmp_path) -> None:
    with TestClient(create_app(settings_for(database, tmp_path))) as client:
        case = a_case(client)
        around = client.get(f"/api/cases/{case['payment']['payment_id']}/around").json()
        nothing = {"payments": 0, "newest": []}
        assert around == {"card": [], "device": nothing, "shop": nothing | {"alerts": 0}}


def test_the_first_requests_may_come_at_once(new_system, lake) -> None:
    """They create the tables of the app, and the name of the lake in DuckDB."""
    settings = new_system.model_copy(update={"lake_root": lake})
    with TestClient(create_app(settings)) as client, ThreadPoolExecutor(16) as threads:
        addresses = ["/api/scores", "/api/search?q=card-00012", "/api/queue", "/api/rules"] * 8
        codes = Counter(answer.status_code for answer in threads.map(client.get, addresses))
    assert codes == {200: len(addresses)}


def test_a_failure_does_not_lose_the_tables_of_the_app(new_system) -> None:
    with connect(new_system.postgres_db) as connection:
        connection.execute("ALTER TABLE alerts RENAME TO elsewhere")
    with TestClient(create_app(new_system), raise_server_exceptions=False) as client:
        assert client.get("/api/queue").status_code == 500
        assert client.get("/api/rules").json() == []


def test_without_a_database_the_answer_says_so(lake) -> None:
    settings = settings_for("nothing", lake).model_copy(update={"postgres_port": 1})
    with TestClient(create_app(settings)) as client:
        answer = client.get("/api/queue")
    assert answer.status_code == 503
    assert answer.json()["detail"] == "PostgreSQL does not answer"


# --- Pages ---


@pytest.mark.parametrize("path", PAGES)
def test_each_page_is_protected_and_knows_the_details(client, path: str) -> None:
    page = client.get(f"/{path}")
    assert page.headers["Content-Security-Policy"].startswith("default-src 'self'")
    assert '"device_days"' in page.text
    assert client.get("/kit/ui.js").status_code == 200
    assert client.get("/elsewhere").status_code == 404


def test_another_name_for_this_computer_opens_nothing(client) -> None:
    """A web site can point its own name to 127.0.0.1."""
    for address in ("/", "/api/queue", "/kit/ui.js"):
        assert client.get(address, headers={"Host": "elsewhere.example:8503"}).status_code == 400


def test_another_web_site_cannot_decide(client) -> None:
    chosen = client.get("/api/queue").json()["cases"][0]["payment_id"]
    content = {"kind": "decision", "decision": "genuine", "seconds": 1}
    body = {"payment_id": chosen, "analyst": ANALYST, "content": content}
    headers = {"Sec-Fetch-Site": "cross-site"}
    assert client.post("/api/steps", json=body, headers=headers).status_code == 403
