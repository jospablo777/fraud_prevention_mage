"""Runs each page with a real Delta table and stand-ins for the three servers."""

from __future__ import annotations

import json
import re
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import httpx2
import psycopg
import pyarrow as pa
import pytest
from conftest import NOW, scored_payment
from streamlit.testing.v1 import AppTest

import risk_viewer
from fraud_prevention_pipeline import risk
from fraud_prevention_pipeline.scorecard import current
from risk_viewer import cases, charts, shared, tables
from risk_viewer.lake import Lake
from risk_viewer.panels import CELL
from risk_viewer.services import ScoringService

RULE = {"cards": 6, "payments": 6, "device_id": "device-1", "first_at": "2026-03-02T11:00:00.000Z"}


def flagged(minute: int, loss: float, detectors: str, **outcome: Any) -> dict[str, Any]:
    """A case as `review_queue` lists it."""
    payment = scored_payment(minute)
    evidence: dict[str, Any] = {}
    if "model" in detectors:
        evidence["model"] = shared.explain(payment)
    if "card_testing" in detectors:
        evidence["card_testing"] = RULE
    settled = {"decision": None, "analyst": None, "decided_at": None, "reported_at": None}
    return (
        payment
        | {"expected_loss": loss, "detectors": detectors, "evidence": evidence, "reasons": "Why"}
        | settled
        | outcome
        | {"is_open": not outcome}
    )


@pytest.fixture
def world(monkeypatch, lake, reports, scoring_server) -> dict[str, Any]:
    """The pages see one open case of each detector and two that are closed."""
    decisions: list[tuple] = []
    found = [
        flagged(60, 832.5, "model", decision="fraud", analyst="ana"),
        flagged(120, 700.0, "model", reported_at=NOW - timedelta(hours=1)),
        flagged(0, 62.5, "model + card_testing"),
        flagged(7, 2.1, "card_testing"),
    ]

    def queue(
        *, only_open: bool = True, detector: str = "", order: str = "level", limit: int = 200
    ) -> list[dict]:
        rows = [row for row in found if detector in row["detectors"]]
        rows = rows[::-1] if order == "newest" else rows
        return [row for row in rows if row["is_open"] or not only_open][:limit]

    per_hour = [{"time": "2026-03-02T11:00:00", "detector": "model", "alerts": 3}]
    monkeypatch.setattr(cases, "queue", queue)
    monkeypatch.setattr(cases, "open_cases", lambda: {"cases": 2, "expected": 64.6})
    monkeypatch.setattr(cases, "alerts_per_hour", lambda _: per_hour)
    monkeypatch.setattr(cases, "verdict", lambda: {"day": date(2026, 3, 1), "findings": []})
    monkeypatch.setattr(cases, "decide", lambda *decision: decisions.append(decision))
    monkeypatch.setattr(shared, "reports", lambda: reports)
    monkeypatch.setattr(shared, "lake", lambda: lake)
    scoring = ScoringService("http://test", "secret", scoring_server.transport)
    monkeypatch.setattr(shared, "scoring_service", lambda: scoring)
    for cached in (shared.review_cost, shared.fraud_by_level, shared.closest):
        cached.clear()
    return {"scoring": scoring_server, "decisions": decisions, "found": found}


def show(name: str) -> None:
    from importlib import import_module

    import_module(f"risk_viewer.views.{name}").render()


def open_page(name: str) -> AppTest:
    app = AppTest.from_function(show, kwargs={"name": name}, default_timeout=30).run()
    assert not app.exception, app.exception
    return app


def metrics(app: AppTest) -> dict[str, str]:
    return {metric.label: metric.value for metric in app.metric}


def words(app: AppTest) -> str:
    return " ".join(part.value for part in [*app.markdown, *app.caption])


def panels(app: AppTest) -> str:
    """The text of the panels, without the style sheet."""
    html = " ".join(part.proto.body for part in app.get("html"))
    return " ".join(
        re.sub(r"<[^>]+>", " ", re.sub(r"<style>.*?</style>", "", html, flags=re.S)).split()
    )


def button(app: AppTest, label: str):
    return next(one for one in app.button if one.label == label)


def select(app: AppTest, label: str):
    return next(one for one in app.selectbox if one.label == label)


def specs(app: AppTest) -> list[dict[str, Any]]:
    """The charts of a page in the form that the browser gets."""
    return [json.loads(chart.proto.spec) for chart in app.get("vega_lite_chart")]


@pytest.mark.usefixtures("world")
def test_overview_covers_the_chosen_period() -> None:
    app = open_page("overview")
    shown = metrics(app)
    assert (shown["Payments"], shown["Alerts of the model"]) == ("1,440", "24")
    assert (shown["Cases to review"], shown["Payment to score"]) == ("2", "40 ms")
    assert "Monday 2 March 2026, 12:00" in words(app) or "Mon 2 March 2026, 12:00" in words(app)
    app.segmented_control[0].set_value("Week").run()
    assert metrics(app)["Payments"] == "10,080"
    assert len(specs(app)) == 4


@pytest.mark.usefixtures("world")
def test_the_queue_shows_open_cases_first() -> None:
    app = open_page("review")
    assert app.dataframe[0].value["expected_loss"].tolist() == [62.5, 2.1]
    app.segmented_control[0].set_value("All").run()
    assert app.dataframe[0].value["state"].tolist() == [
        "fraud, says ana",
        "reported by the cardholder",
        "open",
        "open",
    ]
    app.segmented_control[1].set_value("Card testing rule").run()
    assert app.dataframe[0].value["expected_loss"].tolist() == [62.5, 2.1]
    app.selectbox[0].set_value("Newest").run()
    assert app.dataframe[0].value["expected_loss"].tolist() == [2.1, 62.5]


@pytest.mark.usefixtures("world")
def test_a_case_can_be_opened_in_the_case_desk() -> None:
    app = open_page("review")
    [link] = [one.proto for one in app.get("link_button")]
    assert (link.label, link.url) == ("Open in the Case desk", "http://127.0.0.1:8503/?case=p-0")


@pytest.mark.usefixtures("world")
def test_a_case_shows_its_probability_and_where_it_comes_from() -> None:
    """The points of an alert are rounded. Their sum is the stored probability all the same."""
    said = panels(open_page("review"))
    assert "60.0% High probability of fraud" in said
    assert "Of the 100 payments with the closest probability, 50 were reported as fraud" in said
    assert "← lowers raises → Percentage points" in said


def test_the_points_of_an_alert_sum_to_its_probability(monkeypatch) -> None:
    """An alert keeps three decimals of each point, and 17 of them can miss the last digit."""
    shown: list[str] = []
    monkeypatch.setattr(shared.st, "html", shown.append)
    monkeypatch.setattr(shared.st, "caption", lambda _: None)
    evidence = shared.explain(scored_payment(0))
    exact = risk.chance(evidence["base"] + sum(evidence["points"].values())) / 100
    rough = evidence | {"points": {name: round(p, 3) for name, p in evidence["points"].items()}}
    shared.reasons(rough, exact, 5.0, "")
    shared.reasons(evidence, exact, 5.0, "")
    assert shown[0].split("= <b>")[1] == shown[1].split("= <b>")[1]


@pytest.mark.parametrize("probability", [0.0, 1.0])
def test_a_rounded_probability_has_reasons_too(monkeypatch, probability) -> None:
    shown: list[str] = []
    monkeypatch.setattr(shared.st, "html", shown.append)
    monkeypatch.setattr(shared.st, "caption", lambda _: None)
    shared.reasons(shared.explain(scored_payment(0)), probability, 5.0, "")
    assert shown


@pytest.mark.usefixtures("world")
@pytest.mark.parametrize(
    ("page", "hint"),
    [("review", "computes what another value would change"), ("scorecard", "Change a value")],
)
def test_the_bars_are_no_forecast_and_the_page_says_so(page: str, hint: str) -> None:
    said = words(open_page(page))
    assert said.count("The bars describe this payment as it is.") == 1
    assert hint in said


@pytest.mark.usefixtures("world")
def test_the_queue_names_and_colors_each_probability() -> None:
    styler = open_page("review").dataframe[0].proto.arrow_data.styler
    assert styler.styles.count(charts.LIGHT.tint(risk.level(0.6), CELL)) == 1
    shown = pa.ipc.open_stream(styler.display_values).read_all().to_pylist()
    assert [row["fraud_probability"] for row in shown] == ["60.0% high", "0.04% low"]


@pytest.mark.usefixtures("world")
def test_a_queue_that_is_cut_off_says_so(monkeypatch) -> None:
    assert "The first" not in words(open_page("review"))
    monkeypatch.setattr(cases, "LONGEST_QUEUE", 2)
    assert "The first 2 cases." in words(open_page("review"))


def test_a_decision_needs_a_name(world) -> None:
    app = open_page("review")
    assert button(app, "Fraud").disabled
    app.text_input("analyst").set_value(" ana ").run()
    next(box for box in app.text_input if box.label == "Note").set_value("called them").run()
    button(app, "Fraud").click().run()
    assert not app.exception
    assert world["decisions"] == [("p-0", "fraud", "ana", "called them")]


def shown_case(app: AppTest) -> str:
    """The payment under the table, by the address of its button."""
    [link] = [one.proto for one in app.get("link_button")]
    return link.url.split("case=")[1]


def test_a_new_alert_leaves_the_case_on_the_screen(world) -> None:
    """It may come first in the list while somebody writes a note about another one."""
    app = open_page("review")
    app.text_input("analyst").set_value("ana").run()
    next(box for box in app.text_input if box.label == "Note").set_value("called them").run()
    world["found"].insert(0, flagged(180, 900.0, "model"))
    button(app, "Genuine").click().run()
    assert not app.exception
    assert world["decisions"] == [("p-0", "genuine", "ana", "called them")]
    assert app.dataframe[0].value["expected_loss"].tolist() == [900.0, 62.5, 2.1]
    assert shown_case(app) == "p-0"
    assert app.session_state["queue"]["selection"]["rows"] == [1]


def test_a_decided_case_makes_room_for_the_first(world) -> None:
    app = open_page("review")
    world["found"][2]["is_open"] = False
    app.run()
    assert shown_case(app) == "p-7"


def test_another_list_begins_with_its_first_case(world) -> None:
    app = open_page("review")
    app.selectbox[0].set_value("Newest").run()
    assert shown_case(app) == "p-7"
    world["found"].append(flagged(180, 900.0, "model"))
    app.run()
    assert shown_case(app) == "p-7"


def test_a_row_stands_for_the_payment_that_was_in_it(monkeypatch) -> None:
    from risk_viewer.views import review

    class Session(dict):
        __getattr__ = dict.__getitem__

    session = Session(queue={"selection": {"rows": [1]}})
    monkeypatch.setattr(review.st, "session_state", session)
    review.choose(["p-5", "p-6", "p-7"])
    assert session["case"] == "p-6"
    session["queue"] = {"selection": {"rows": []}}
    review.choose(["p-5", "p-6", "p-7"])
    assert session["case"] is None


def test_a_decision_without_the_database_says_so(world, monkeypatch) -> None:
    def refuse(*_: Any) -> None:
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(cases, "decide", refuse)
    app = open_page("review")
    app.text_input("analyst").set_value("ana").run()
    button(app, "Fraud").click().run()
    assert not app.exception
    assert "PostgreSQL did not answer" in app.error[0].value
    assert world["decisions"] == []


@pytest.mark.usefixtures("world")
def test_a_case_of_the_rule_is_explained_too() -> None:
    app = open_page("review")
    assert "6 times with 6 cards" in app.warning[0].value
    app.segmented_control[1].set_value("Card testing rule").run()
    assert not app.exception
    assert specs(app)


@pytest.mark.usefixtures("world")
def test_a_case_comes_with_the_history_of_its_card_and_its_device() -> None:
    app = open_page("review")
    assert "The last 40 payments of the card" in words(app)
    assert "The last 40 payments of device device-0, with 5 cards" in words(app)
    app.segmented_control[1].set_value("Card testing rule").run()
    assert app.dataframe[-1].value["card_id"].nunique() == 5


@pytest.mark.usefixtures("world")
def test_a_device_seen_once_needs_no_chart(monkeypatch) -> None:
    monkeypatch.setattr(Lake, "history", lambda *_: [scored_payment(0)])
    app = open_page("review")
    assert "Device device-0 made no other payment" in words(app)
    assert len(app.dataframe) == 1


@pytest.mark.usefixtures("world")
def test_scenarios_fill_the_form() -> None:
    app = open_page("scorecard")
    assert "No alert: a review costs" in words(app)
    assert "Low probability of fraud" in panels(app)
    app.pills[0].set_value("Stolen number").run()
    assert not app.exception
    assert "Alert: the expected loss is higher" in words(app)
    assert "High probability of fraud" in panels(app)
    assert app.number_input[0].value == 349


@pytest.mark.usefixtures("world")
def test_every_feature_has_a_chart() -> None:
    app = open_page("scorecard")
    for label, options in (("Feature", current().features), ("Pair", tables.pairs())):
        for option in options:
            select(app, label).set_value(option).run()
            assert not app.exception, app.exception


@pytest.mark.usefixtures("world")
def test_health_measures_a_week_against_the_reports() -> None:
    app = open_page("health")
    shown = metrics(app)
    assert shown["Precision"] == "50.0%"
    assert shown["Recall"] == f"{84 / 85:.1%}"
    assert shown["Fraud without one"] == "€100.00"
    tested = tables.content()["tested_on"]["against_reports"]
    for choice, days in (("1 week", "7"), ("1 day", "1")):
        app.segmented_control[0].set_value(choice).run()
        gap = 100 * (0.5 - tested[days]["precision"])
        assert app.metric[1].delta == f"{gap:+.1f} points against the usual share"


@pytest.mark.usefixtures("world")
@pytest.mark.parametrize(
    ("severity", "shown"), [("alarm", "error"), ("watch", "warning"), (None, "info")]
)
def test_health_begins_with_the_verdict_of_the_monitor(monkeypatch, severity, shown) -> None:
    assert "Sunday 1 March" in open_page("health").success[0].value
    finding = {"severity": severity, "title": "Devices go missing", "text": "Since Monday."}
    last = severity and {"day": date(2026, 3, 9), "findings": [finding]}
    monkeypatch.setattr(cases, "verdict", lambda: last)
    app = open_page("health")
    [message] = app.get(shown)
    assert ("Devices go missing" if severity else "not judged a day yet") in message.value
    [link] = [one.proto for one in app.get("link_button")]
    assert (link.label, link.url) == ("Model watch", "http://127.0.0.1:8502/")


def test_review_cost_needs_a_reason(world) -> None:
    app = open_page("health")
    app.number_input[0].set_value(8.0)
    button(app, "Apply").click().run()
    assert world["scoring"].changes == []
    assert "name and a reason" in app.warning[0].value
    for box, text in (("Your name", "ana"), ("Reason", "weekend team")):
        next(one for one in app.text_input if one.label == box).set_value(text)
    button(app, "Apply").click().run()
    assert not app.exception
    [(method, _, body)] = world["scoring"].changes
    assert (method, body) == ("PUT", {"value": 8.0, "by": "ana", "reason": "weekend team"})
    assert app.dataframe[-1].value["Review cost"].tolist() == [8.0]


@pytest.mark.usefixtures("world")
def test_streams_page_shows_a_failure() -> None:
    app = open_page("streams")
    for expected in ("store_alerts", "failed", "no table"):
        assert expected in words(app)
    assert [metric.value for metric in app.metric][:4] == ["3,600", "5,200", "3", "4.9 ms"]


@pytest.mark.usefixtures("world")
def test_a_silent_service_is_named(monkeypatch) -> None:
    def refuse(request: httpx2.Request) -> httpx2.Response:
        raise httpx2.ConnectError("refused", request=request)

    silent = httpx2.MockTransport(refuse)
    monkeypatch.setattr(shared, "scoring_service", lambda: ScoringService("http://x", "", silent))
    assert "did not answer" in open_page("streams").error[0].value


@pytest.mark.usefixtures("world")
@pytest.mark.parametrize("page", ["overview", "review", "health"])
def test_a_silent_database_is_named(monkeypatch, page: str) -> None:
    def refuse(*_: Any, **__: Any) -> None:
        raise psycopg.OperationalError("connection refused")

    for name in ("open_cases", "queue", "verdict"):
        monkeypatch.setattr(cases, name, refuse)
    monkeypatch.setattr(shared, "reports", refuse)
    assert "PostgreSQL did not answer" in open_page(page).error[0].value


@pytest.mark.usefixtures("world")
def test_pages_wait_for_the_first_payments(monkeypatch, tmp_path) -> None:
    empty = shared.Lake(str(tmp_path))
    monkeypatch.setattr(shared, "lake", lambda: empty)
    for page in ("overview", "health"):
        assert "No scored payments yet" in open_page(page).info[0].value


@pytest.mark.usefixtures("world")
@pytest.mark.parametrize("young_lake", ["created"], indirect=True)
@pytest.mark.parametrize(
    ("page", "message"),
    [
        ("overview", "No scored payments yet"),
        ("health", "No scored payments yet"),
        ("review", "does not hold these payments"),
    ],
)
def test_pages_wait_while_the_table_is_empty(
    monkeypatch, young_lake: Lake, page: str, message: str
) -> None:
    monkeypatch.setattr(shared, "lake", lambda: young_lake)
    assert message in open_page(page).info[0].value


@pytest.mark.usefixtures("world")
@pytest.mark.parametrize("young_lake", ["first minutes", "new day"], indirect=True)
@pytest.mark.parametrize("page", ["overview", "review", "health"])
def test_pages_work_while_the_stream_starts(monkeypatch, young_lake: Lake, page: str) -> None:
    monkeypatch.setattr(shared, "lake", lambda: young_lake)
    monkeypatch.setattr(cases, "alerts_per_hour", lambda _: [])
    open_page(page)


def test_no_folder_is_called_pages() -> None:
    """Streamlit runs the files of such a folder as scripts, and a deep link shows nothing."""
    assert not Path(risk_viewer.__file__).with_name("pages").exists()
