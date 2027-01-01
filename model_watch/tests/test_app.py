"""What the pages ask for: the results of the pipelines, and the way to the simulated bank."""

import gzip
import re

import httpx2
import psycopg
import pytest
from conftest import SERVER, settings_for
from fastapi.testclient import TestClient

from model_watch.app import PAGES, create_app

pytestmark = pytest.mark.postgres


def test_the_monitor_has_one_value_per_day(client) -> None:
    monitor = client.get("/api/monitor").json()
    days = monitor["days"]
    assert (len(days), days[0], days[-1]) == (34, "2026-02-16", "2026-03-21")
    assert days == sorted(days)
    for name in ("payments", "reports", "findings", "states"):
        assert len(monitor[name]) == len(days)
    for subjects in monitor["measures"].values():
        for columns in subjects.values():
            assert len(columns["value"]) == len(days)
            for name in ("usual", "low", "high"):
                assert not isinstance(columns[name], list) or len(columns[name]) == len(days)


def test_an_old_bank_shows_its_last_days(client, monkeypatch) -> None:
    assert not client.get("/api/monitor").json()["has_older"]
    monkeypatch.setattr("model_watch.store.MOST_DAYS", 10)
    monitor = client.get("/api/monitor").json()
    assert (monitor["has_older"], len(monitor["days"])) == (True, 10)
    assert monitor["days"][-1] == "2026-03-21"


def test_it_names_the_cause(client) -> None:
    monitor = client.get("/api/monitor").json()
    first = monitor["days"].index("2026-03-02")
    assert all(not findings for findings in monitor["findings"][:first])
    causes = {one["cause"] for findings in monitor["findings"][first:] for one in findings}
    assert causes == {"fraud_changed"}
    evidence = {tuple(name) for name in monitor["findings"][-1][0]["evidence"]}
    known = {(name, one) for name, subjects in monitor["measures"].items() for one in subjects}
    assert evidence <= known


def test_without_news_the_answer_is_empty(client) -> None:
    first = client.get("/api/monitor")
    again = client.get("/api/monitor", headers={"If-None-Match": first.headers["ETag"]})
    assert (again.status_code, again.content) == (304, b"")
    # A server in front of the app may mark the tag as weak when it compresses the answer.
    weak = client.get("/api/monitor", headers={"If-None-Match": f"W/{first.headers['ETag']}"})
    assert weak.status_code == 304


def test_a_day_has_its_details(client) -> None:
    details = client.get("/api/days/2026-03-21").json()
    assert sum(details["shares"]["amount"]["now"]) == pytest.approx(1, abs=0.001)
    [first, *_] = details["missed"]["examples"]["payments"]
    assert {"payment_id", "card_id", "amount", "probability", "reasons"} <= set(first)
    assert client.get("/api/days/2020-01-01").json() == {}
    assert client.get("/api/days/tomorrow").status_code == 422


def test_hours_come_with_what_is_usual(client) -> None:
    content = client.get("/api/hours", params={"days": 3}).json()
    assert len(content["hours"]) == 72
    for columns in content["signals"].values():
        assert {len(values) for values in columns.values()} == {72}
    score = content["signals"]["score"]
    assert all(0 < value < 0.01 for value in score["value"])
    assert all(low < high for low, high in zip(score["low"], score["high"], strict=True))


def test_hours_and_changes_belong_to_the_scorecard_in_use(client, example) -> None:
    before = client.get("/api/hours").json()
    hour = {"at": "2026-03-20T10:00Z", "signal": "online"}
    add = (
        "INSERT INTO monitoring.shifts VALUES"
        " (%(version)s, %(signal)s, %(at)s, %(at)s, 0.5, 0.25, 1, false, %(is_sure)s)"
    )
    with psycopg.connect(dbname=example, **SERVER) as connection:
        connection.execute(
            "INSERT INTO monitoring.hours VALUES ('1.9.0', %(at)s, %(signal)s, 0.9)", hour
        )
        for version, is_sure in (("1.9.0", True), ("2.0.0", False)):
            connection.execute(add, hour | {"version": version, "is_sure": is_sure})
        connection.commit()
        try:
            assert client.get("/api/hours").json() == before
            connection.execute("UPDATE monitoring.shifts SET is_sure = true")
            connection.commit()
            [shift] = client.get("/api/hours").json()["shifts"]
        finally:
            connection.execute("DELETE FROM monitoring.hours WHERE model_version = '1.9.0'")
            connection.execute("DELETE FROM monitoring.shifts")
    assert (shift["signal"], shift["value"], shift["is_back"]) == ("online", 0.5, False)


def test_a_value_that_is_no_number_is_left_out(client, example) -> None:
    with psycopg.connect(dbname=example, **SERVER) as connection:
        hour = "SELECT max(hour) FROM monitoring.hours"
        change = "UPDATE monitoring.hours SET value = %s WHERE signal = 'online' AND hour = ({})"
        [[before]] = connection.execute(
            f"SELECT value FROM monitoring.hours WHERE signal = 'online' AND hour = ({hour})"
        )
        connection.execute(change.format(hour), ["Infinity"])
        connection.commit()
        try:
            values = client.get("/api/hours").json()["signals"]["online"]["value"]
        finally:
            connection.execute(change.format(hour), [before])
    assert values[-1] is None
    assert None not in values[:-1]


def test_before_the_first_run_nothing_is_ready(empty) -> None:
    with TestClient(create_app(settings_for(empty))) as client:
        assert client.get("/api/monitor").json() == {"ready": False}
        assert client.get("/api/days/2026-03-02").json() == {}
        assert client.get("/api/hours").json() == {"hours": [], "signals": {}, "shifts": []}
        assert client.get("/api/reports/2026-03-02").status_code == 404


def test_a_missing_database_is_named() -> None:
    settings = settings_for("nothing").model_copy(update={"postgres_port": 1})
    app = create_app(settings)
    with TestClient(app) as client:
        app.state.store.pool.timeout = 0.2
        answer = client.get("/api/monitor")
    assert answer.status_code == 503
    assert answer.json() == {"detail": "PostgreSQL does not answer"}


def test_the_report_of_evidently_cannot_reach_the_app(client, example) -> None:
    page = b"<html><script>1</script></html>"
    with psycopg.connect(dbname=example, **SERVER) as connection:
        connection.execute(
            "INSERT INTO monitoring.reports (day, html) VALUES ('2026-03-21', %s)"
            " ON CONFLICT DO NOTHING",
            [gzip.compress(page)],
        )
    answer = client.get("/api/reports/2026-03-21")
    assert answer.content == page
    policy = answer.headers["Content-Security-Policy"]
    assert policy.startswith("sandbox allow-scripts")
    assert "allow-same-origin" not in policy
    assert client.head("/api/reports/2026-03-21").status_code == 200
    assert client.head("/api/reports/2026-03-20").status_code == 404


def test_a_report_is_made_on_request(client, service) -> None:
    address = "/v1/pipelines/report_day/runs"
    service.answers[address] = (200, {"status": "completed"})
    assert client.post("/api/reports/2026-03-20").json() == {"report": "/api/reports/2026-03-20"}
    [(method, path, body, token)] = service.asked
    assert (method, path) == ("POST", f"{address}?wait=120")
    assert body == b'{"variables":{"day":"2026-03-20"}}'
    assert token == "Bearer local-only"
    service.answers[address] = (200, {"status": "failed", "error": "no payments"})
    answer = client.post("/api/reports/2026-03-20")
    assert answer.status_code == 502
    assert "no payments" in answer.json()["detail"]


def test_the_monitoring_is_watched_too(client, service) -> None:
    """Each scheduled pipeline alone, because a quiet one would hide behind the others."""

    def ran(pipeline: str, *statuses: str) -> None:
        runs = [
            {"pipeline": pipeline, "status": status, "started_at": f"{9 - place}"}
            | ({"error": "disk full"} if status == "failed" else {})
            for place, status in enumerate(statuses)
        ]
        service.answers[f"/v1/runs?pipeline={pipeline}&limit=5"] = (200, {"runs": runs})

    ran("judge_days", "running", "failed", "completed")
    ran("watch_hours", "completed", "failed")
    ran("set_reference")
    content = client.get("/api/service").json()
    assert content["reachable"] is True
    pipelines = content["pipelines"]
    assert set(pipelines) == {"judge_days", "watch_hours", "set_reference"}
    assert (pipelines["judge_days"]["status"], pipelines["judge_days"]["error"]) == (
        "failed",
        "disk full",
    )
    assert pipelines["watch_hours"]["status"] == "completed"
    assert pipelines["set_reference"] is None
    service.answers.clear()
    assert client.get("/api/service").json()["reachable"] is False


def test_another_name_for_this_computer_opens_nothing(client) -> None:
    """A web site can point its own name to 127.0.0.1."""
    for address in ("/", "/api/monitor", "/kit/ui.js"):
        assert client.get(address, headers={"Host": "elsewhere.example:8502"}).status_code == 400


@pytest.mark.parametrize("site", ["cross-site", "same-site"])
def test_another_web_site_changes_nothing(client, site) -> None:
    answer = client.post("/api/lab/calm", headers={"Sec-Fetch-Site": site})
    assert answer.status_code == 403
    assert client.post("/api/lab/calm", headers={"Sec-Fetch-Site": "same-origin"}).is_success


def test_the_way_to_the_bank_is_open_for_what_the_pages_need(client) -> None:
    assert client.get("/api/lab/status").json()["running"] is False
    change = {"kind": "price_rise", "in_days": 3}
    answer = client.post("/api/lab/changes", json=change)
    assert answer.status_code == 201
    number = answer.json()["number"]
    assert client.post(f"/api/lab/changes/{number}/end").json()["ends_at"]
    wrong = client.post("/api/lab/changes", json={"kind": "nothing"})
    assert wrong.status_code == 422
    file = client.post(
        "/api/lab/scenario", content="changes: [{}]", headers={"Content-Type": "application/yaml"}
    )
    assert file.status_code == 422
    assert "title" in file.json()["detail"]
    assert client.get("/api/lab/metrics").status_code == 404
    assert client.get("/api/lab/docs").status_code == 404


def test_the_lab_knows_what_became_of_every_theft(client, thefts) -> None:
    truth = client.get("/api/truth", params={"days": 7}).json()
    assert (len(truth["days"]), truth["days"][-1]) == (7, "2026-03-21")
    last = [one for one in thefts if one["event_time"] >= "2026-03-21T04"]
    cards = {(one["scheme"], one["card_id"]) for one in last}
    assert cards
    for scheme, columns in truth["schemes"].items():
        assert {len(values) for values in columns.values()} == {7}
        assert columns["thefts"][-1] == sum(name == scheme for name, _ in cards)
        for outcome, of in (("found", "stolen_number"), ("by_rule", "card_testing")):
            assert columns[outcome] == (columns["thefts"] if scheme == of else [0] * 7)
        assert columns["reported"] == columns["found"]
        amounts = [one["amount"] for one in last if one["scheme"] == scheme]
        missed = 0 if sum(columns["found"] + columns["by_rule"]) else sum(amounts)
        assert columns["missed_euros"][-1] == pytest.approx(missed)


def test_a_day_that_is_over_is_simulated_once(client, monkeypatch) -> None:
    asked = []
    ask = httpx2.AsyncClient.get

    async def noted(self, url, **options):
        asked.append(url)
        return await ask(self, url, **options)

    monkeypatch.setattr(httpx2.AsyncClient, "get", noted)
    first, again = (client.get("/api/truth", params={"days": 3}) for _ in range(2))
    assert first.json() == again.json()
    assert asked.count("/status") == 2
    assert len([url for url in asked if url.startswith("/days/")]) == 3


def test_without_a_simulated_bank_its_pages_are_absent(example) -> None:
    with TestClient(create_app(settings_for(example))) as client:
        assert client.get("/api/lab/status").status_code == 404
        assert client.get("/api/truth").status_code == 404
        assert '"lab": false' in client.get("/").text


def test_a_silent_bank_is_named(example) -> None:
    app = create_app(settings_for(example, simulator_url="http://127.0.0.1:1"))
    with TestClient(app) as client:
        answers = [client.get("/api/lab/status"), client.get("/api/truth")]
    for answer in answers:
        assert (answer.status_code, answer.json()["detail"]) == (
            502,
            "The simulated bank does not answer",
        )


def test_every_page_names_files_that_exist(client) -> None:
    pages = {client.get(f"/{name}").text for name in PAGES}
    assert len(pages) == 1
    files = re.findall(r'(?:src|href)="(/[^"]+)"', pages.pop())
    assert "/app.js" in files
    assert "/pages/overview.js" in files
    assert "/kit/plot.js" in files
    for file in files:
        answer = client.get(file)
        assert answer.is_success, file
        assert answer.headers["X-Content-Type-Options"] == "nosniff"
        # Each module imports only files that the page loads too.
        if file.endswith(".js"):
            folder = file.rsplit("/", 1)[0]
            for name in re.findall(r'from\s*"(\.[^"]+)"', answer.text):
                parts = [*folder.split("/"), *name.split("/")]
                path: list[str] = []
                for part in parts:
                    path = path[:-1] if part == ".." else path if part == "." else [*path, part]
                assert "/".join(path) in files, f"{file} imports {name}"
