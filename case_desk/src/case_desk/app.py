"""The web app: its pages, and the addresses from which they get their data."""

from __future__ import annotations

import json
import random
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from functools import cache
from pathlib import Path
from typing import Annotated, Any

from fastapi import FastAPI, HTTPException, Query, Request, Response, status

from case_desk import bodies, case
from case_desk.advice import checks
from case_desk.lake import Lake, NoPayments
from case_desk.questions import Questions, checked
from case_desk.queue import Filter, Order, sort
from case_desk.settings import Settings
from case_desk.store import Store
from fraud_prevention_pipeline.explanations import NAMES, THEME, THEMES, value_text
from fraud_prevention_pipeline.features import CATEGORIES, CHANNELS
from fraud_prevention_pipeline.risk import LEVELS, level
from fraud_prevention_pipeline.rules import read as read_rule
from fraud_prevention_pipeline.scorecard import MODELS
from fraud_prevention_pipeline.whatif import LADDERS, RANGES
from web_kit.serve import add_pages, if_changed

WEB = Path(__file__).with_name("web")
PAGES = ("", "patterns", "model", "specialists", "practice")
FACTS = (
    "effects",
    "importance",
    "patterns",
    "results",
    "rules",
    "rules_of_thumb",
    "sample",
    "track_record",
    "unusual_payments",
    "usual",
)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    store, lake, desk = Store(settings), Lake(settings.lake_root), Questions()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        store.pool.open()
        yield
        store.pool.close()

    app = FastAPI(title="Case desk", version="2.1.0", lifespan=lifespan)
    app.state.store = store

    def stored(payment_id: str) -> dict[str, Any] | None:
        """A payment from the lake. None if the table does not exist yet or never had it."""
        try:
            return lake.payment(payment_id)
        except NoPayments:
            return None

    def unknown(payment_id: str) -> HTTPException:
        """The address may be that of an old payment, which the lake has deleted since."""
        try:
            first = lake.first_date()
            since = f" since {first.day} {first:%B}"
        except NoPayments:
            since = ""
        return HTTPException(status.HTTP_404_NOT_FOUND, f"No payment{since} is called {payment_id}")

    def subject(payment_id: str) -> tuple[case.Subject, dict[str, Any] | None]:
        """A payment, and its alert if it has one. Only the lake knows the others."""
        alert = store.alert(payment_id)
        needs_lake = alert is None or "model" not in alert["evidence"]
        found = case.Subject.read(alert, stored(payment_id) if needs_lake else None, desk)
        if found is None:
            raise unknown(payment_id)
        return found, alert

    # --- Cases ---

    @app.get("/api/queue")
    def open_cases(request: Request, order: Order = "level", only: Filter = "all") -> Response:
        """The first open cases in an order, with their two strongest themes."""
        content = store.queue()
        content |= sort(content.pop("cases"), order, only)
        for row in content["cases"]:
            row["themes"] = _main_themes(row.pop("points") or {})
        return if_changed(request, content)

    @app.get("/api/decided")
    def decided(request: Request) -> Response:
        """The last decisions about payments that can still be opened.

        PostgreSQL has the details of the scorecard's alerts, the lake those of the others. A
        decision stays when the lake deletes an old payment, but there is nothing to show.
        """
        rows = store.decided()
        others = [row["payment_id"] for row in rows if not row.pop("has_details")]
        try:
            found = {one["payment_id"]: one for one in lake.payments(others)} if others else {}
        except NoPayments:
            found = {}
        gone = set(others) - set(found)
        rows = [row | found.get(row["payment_id"], {}) for row in rows]
        return if_changed(
            request,
            [row | {"level": _level(row)} for row in rows if row["payment_id"] not in gone],
        )

    @app.get("/api/cases/{payment_id}")
    def opened(request: Request, payment_id: bodies.PaymentId) -> Response:
        """Everything about a case except what needs the history of the card."""
        about, alert = subject(payment_id)
        analysis = store.analysis(payment_id) if alert else None
        names = ("usual", "track_record", "patterns", "rules_of_thumb")
        facts = {name: _content(store, name) for name in names}
        usual = store.usual()
        found = case.details(about, usual, facts["usual"])
        points = {one["feature"]: one["points"] for one in found}
        groups = case.themes(found, about.base)
        similar = analysis and analysis["similar_cases"]
        rows = similar["closest"] + similar["exception"] if similar else []
        outcome = alert or store.outcome(payment_id)
        score = case.score(about, desk)
        target = case.next_level(score["now"]["level"])
        content = {
            "payment": about.payment,
            "score": score,
            "headline": case.headline(groups),
            "values": about.values,
            "details": found,
            "themes": groups,
            "pairs": case.pairs(about, desk),
            "checks": checks(points, about.values, about.payment),
            "detectors": alert["detectors"] if alert else [],
            "bots": alert["evidence"].get("card_testing") if alert else None,
            "outcome": {
                name: outcome.get(name)
                for name in ("reported_at", "decision", "analyst", "decided_at")
            },
            "is_open": bool(
                alert
                and alert["is_recent"]
                and alert["reported_at"] is None
                and alert["decision"] is None
            ),
            "unusual": case.unusual(
                analysis["unusual"] if analysis else None,
                about,
                None if analysis else store.usual(about.payment["event_time"]),
            ),
            "second": case.second_opinion(analysis["second_opinion"]) if analysis else None,
            "versions": analysis["versions"]
            if analysis
            else desk.versions.probability([about.values])[0].tolist(),
            "pattern": case.pattern(analysis and analysis["pattern"], facts["patterns"]),
            "compared_until": analysis and analysis["compared_until"],
            "similar": case.past(
                similar, store.past([one["payment_id"] for one in rows]), about, desk
            )
            if similar
            else None,
            "thumb": case.rule_of_thumb(about, facts["rules_of_thumb"]),
            "record": case.record(facts["track_record"], about, analysis),
            "next_level": target,
            "changes": desk.smallest_changes(about.values, target, usual),
            "steps": store.steps(payment_id),
        }
        return if_changed(request, content)

    @app.get("/api/cases/{payment_id}/around")
    def around(request: Request, payment_id: bodies.PaymentId) -> Response:
        """The history of the card, and payments with the same device or at the same shop."""
        row = store.alert(payment_id) or stored(payment_id)
        if row is None:
            raise unknown(payment_id)
        try:
            content = {
                "card": lake.of_card(row["card_id"]),
                "device": lake.of_device(row["device_id"], row["card_id"])
                if row["device_id"]
                else {"payments": 0, "newest": []},
                "shop": lake.of_shop(row["merchant_id"], row["event_time"], row["card_id"]),
            }
        except NoPayments:
            nothing = {"payments": 0, "newest": []}
            content = {"card": [], "device": nothing, "shop": nothing | {"alerts": 0}}
        groups = (content["card"], content["device"]["newest"], content["shop"]["newest"])
        outcomes = store.outcomes([one["payment_id"] for group in groups for one in group])
        for group in groups:
            for one in group:
                one |= {"outcome": outcomes.get(one["payment_id"]), "level": _level(one)}
        return if_changed(request, content)

    @app.get("/api/search")
    def search(q: Annotated[str, Query(min_length=1, max_length=64)]) -> list[dict[str, Any]]:
        """Payments by their number, or the newest ones of a card, a shop or a device."""
        text = q.strip()
        column = next(
            (f"{name}_id" for name in ("card", "merchant") if text.startswith(PREFIX[name])), None
        )
        rows = lake.found(column or "payment_id", text)
        if not rows and column is None:
            rows = lake.found("device_id", text)
        outcomes = store.outcomes([one["payment_id"] for one in rows])
        return [
            one | {"outcome": outcomes.get(one["payment_id"]), "level": _level(one)} for one in rows
        ]

    @app.get("/api/scores")
    def scores(request: Request) -> Response:
        """How many payments of the last week had which score."""
        return if_changed(request, lake.scores())

    # --- What if ---

    @app.post("/api/whatif")
    def what_if(asked: bodies.WhatIf) -> dict[str, Any]:
        """The score with some details changed, and what each change does."""
        return desk.if_changed(checked(asked.values), asked.changes, store.usual())

    @app.post("/api/whatif/curves")
    def curves(asked: bodies.Question) -> dict[str, Any]:
        """The score for every value of each detail."""
        return desk.curves(checked(asked.values), store.usual())

    @app.post("/api/whatif/changes")
    def changes(asked: bodies.Changes) -> dict[str, Any]:
        """The smallest changes that lead to another level."""
        return desk.smallest_changes(
            checked(asked.values),
            asked.target,
            store.usual(),
            most=asked.most,
            locked=asked.locked,
            only_realistic=asked.only_realistic,
        )

    @app.post("/api/whatif/map")
    def grid(asked: bodies.Map) -> dict[str, Any]:
        """The score for the values of two details at once."""
        if asked.across == asked.up:
            raise ValueError("A map needs two different details")
        return desk.grid(checked(asked.values), asked.across, asked.up, store.usual())

    # --- What analysts do ---

    @app.post("/api/steps", status_code=status.HTTP_201_CREATED)
    def add_step(step: bodies.Step) -> list[dict[str, Any]]:
        """Keeps what an analyst did. A scenario and a decision also keep the score."""
        content = step.content.model_dump(exclude={"kind"})
        if step.content.kind in ("scenario", "decision"):
            about, _ = subject(step.payment_id)
            if step.content.kind == "scenario":
                answer = desk.if_changed(about.values, step.content.changes, store.usual())
                names = ("probability", "level", "versions", "seen")
                content |= {name: answer.get(name) for name in names}
            else:
                analysis = store.analysis(step.payment_id)
                content["score"] = {
                    "probability": about.probability,
                    "level": about.level,
                    "version": about.version,
                    "points": about.points,
                    "second": analysis and analysis["second_opinion"]["probability"],
                    "unusual": analysis and (analysis["unusual"] or {}).get("label"),
                }
        store.add_step(step.payment_id, step.content.kind, step.analyst, content)
        return store.steps(step.payment_id)

    @app.get("/api/feedback")
    def feedback(request: Request) -> Response:
        return if_changed(request, store.feedback())

    # --- Patterns and rules ---

    @app.get("/api/facts/{name}")
    def fact(request: Request, name: str) -> Response:
        """What the case analysis wrote about many payments, and the days it describes."""
        if name not in FACTS:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"No facts are called {name}")
        return if_changed(request, store.fact(name) or {"name": name, "content": None})

    @app.get("/api/rules")
    def rules(request: Request) -> Response:
        """The rules that analysts proposed."""
        return if_changed(request, store.rules())

    def tested(conditions: list[dict[str, Any]]) -> dict[str, Any]:
        rule = read_rule(conditions)
        reported, flagged, closed = store.known()
        if closed is None:
            raise NoPayments
        result = lake.tested(rule, reported, flagged, closed)
        result |= {"closed_before": closed, "examples": lake.examples(rule, reported, closed)}
        return result | {
            "review_cost": desk.card.review_cost,
            "fraud_fee": desk.card.fraud_fee,
        }

    @app.post("/api/rules/test")
    def test_rule(asked: bodies.RuleTest) -> dict[str, Any]:
        """What a rule would have found on the days that the lake still has."""
        return tested(asked.conditions)

    @app.post("/api/rules", status_code=status.HTTP_201_CREATED)
    def add_rule(asked: bodies.Proposal) -> dict[str, int]:
        """Proposes a rule. Somebody else decides if a stream gets it."""
        result = tested(asked.conditions)
        del result["examples"]
        content = json.loads(json.dumps(result, default=str))
        return {"rule_id": store.add_rule(result["conditions"], asked.note, content, asked.analyst)}

    @app.delete("/api/rules/{rule_id}", status_code=status.HTTP_204_NO_CONTENT)
    def withdraw_rule(rule_id: int) -> None:
        if not store.withdraw_rule(rule_id):
            raise HTTPException(status.HTTP_404_NOT_FOUND, "No open proposal has this number")

    # --- The model ---

    @app.get("/api/model")
    def model(request: Request) -> Response:
        """The scorecard, the results of its tests, and the last verdict of the monitoring."""
        card = desk.card
        content = {
            "version": card.version,
            "base": card.base,
            "review_cost": card.review_cost,
            "fraud_fee": card.fraud_fee,
            "tested_on": card.tested_on,
            "details": len(card.features),
            "pairs": [
                [axis.feature for axis in term.axes] for term in card.terms if len(term.axes) == 2
            ],
            "checks": _training_checks(),
            "verdict": store.verdict(),
        }
        return if_changed(request, content)

    # --- Practice ---

    @app.get("/api/practice/case")
    def practice_case(analyst: bodies.Name, shown: bodies.Shown | None = None) -> dict[str, Any]:
        """A closed case by chance. Without `shown`, chance also decides what the page shows."""
        payment_id = store.practice_case(analyst)
        if payment_id is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "There is no closed case left")
        shown = shown or random.choice(bodies.SHOWN)
        about, _ = subject(payment_id)
        found = case.details(about, store.usual(), None)
        return {"shown": shown, **_without_secrets(about, found, shown, desk)}

    @app.post("/api/practice", status_code=status.HTTP_201_CREATED)
    def answer(given: bodies.Answer) -> dict[str, Any]:
        """Keeps the answer, and says how the case ended."""
        found = store.add_answer(given.model_dump())
        if found is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "No alert has this number")
        return found

    @app.get("/api/practice")
    def practice_results(request: Request, analyst: bodies.Name) -> Response:
        return if_changed(request, store.practice_results(analyst))

    @app.exception_handler(ValueError)
    async def wrong_question(_: Request, error: ValueError) -> Response:
        """The modules of the pipeline raise it with a sentence for the reader."""
        content = json.dumps({"detail": str(error)})
        return Response(content, status.HTTP_422_UNPROCESSABLE_CONTENT, media_type=JSON)

    @app.exception_handler(NoPayments)
    async def nothing_yet(_: Request, __: NoPayments) -> Response:
        content = json.dumps({"detail": "No payment has a score yet. Wait a few seconds."})
        return Response(content, status.HTTP_503_SERVICE_UNAVAILABLE, media_type=JSON)

    add_pages(app, settings, WEB, PAGES, _names(settings))
    return app


JSON = "application/json"
PREFIX = {"card": "card-", "merchant": "shop-"}


def _level(row: Mapping[str, Any]) -> str | None:
    probability = row["probability"]
    return None if probability is None else level(probability).name


def _main_themes(points: Mapping[str, float]) -> list[str]:
    """The two themes that raise a score the most."""
    sums: dict[str, float] = {}
    for feature, value in points.items():
        sums[THEME[feature]] = sums.get(THEME[feature], 0) + value
    return [theme for theme in sorted(sums, key=lambda one: -sums[one]) if sums[theme] > 0][:2]


def _content(store: Store, name: str) -> dict[str, Any] | None:
    row = store.fact(name)
    return row and row["content"]


def _without_secrets(
    about: case.Subject, found: list[dict[str, Any]], shown: str, desk: Questions
) -> dict[str, Any]:
    """Only what the page may show. The rest never leaves the server."""
    content: dict[str, Any] = {"payment": about.payment}
    secret = () if shown == "reasons" else ("points", "log_odds")
    content["details"] = [
        {name: value for name, value in one.items() if name not in secret} for one in found
    ]
    if shown != "facts":
        content["score"] = case.score(about, desk)
    if shown == "reasons":
        groups = case.themes(found, about.base)
        content |= {"themes": groups, "headline": case.headline(groups)}
    return content


@cache
def _training_checks() -> dict[str, Any]:
    """What the training measured: the second model, the versions, and its own cases."""
    return json.loads((MODELS / "checks.json").read_text())


def _names(settings: Settings) -> dict[str, Any]:
    """What the scripts need before they ask for anything."""
    return {
        "names": NAMES,
        "themes": THEMES,
        "levels": [{"name": one.name, "start": one.start} for one in LEVELS],
        "choices": {"channel": CHANNELS, "category": CATEGORIES},
        "ladders": {
            name: [{"value": one, "text": value_text(name, one)} for one in values]
            for name, values in LADDERS.items()
        },
        "ranges": RANGES,
        "dashboard_port": settings.dashboard_port,
        "watch_port": settings.watch_port,
    }
