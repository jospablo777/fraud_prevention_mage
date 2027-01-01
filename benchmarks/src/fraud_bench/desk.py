"""Works through cases as an analyst does, and compares the answers with the stores."""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from functools import partial
from typing import Any

import httpx2

from fraud_bench.stack import Stack

OPENED = 20  # cases
FACTS = (
    *("usual", "unusual_payments", "patterns", "rules", "track_record", "results"),
    *("importance", "sample", "effects", "rules_of_thumb"),
)
ANALYST = "the check"


def visit(stack: Stack, seconds: float) -> dict[str, Any]:
    """`problems` is empty if the Case desk says what the lake and PostgreSQL hold.

    Waits for the service `case-analysis` to answer for every case. It stops the bank before,
    because a large one has new cases faster than they are counted. The last case of the queue
    gets a decision, because a case that is decided must leave the queue.
    """
    began = time.monotonic()
    _wait_for(partial(_missing_facts, stack), began + seconds)
    with stack.paused():
        _wait_for(partial(_cases_without_answer, stack), began + seconds)
        answered = time.monotonic() - began
        found = _compare(stack, httpx2.Client(base_url=os.environ["DESK_URL"], timeout=30))
    return {"seconds_for_answers": round(answered), **found}


def _wait_for(missing: Callable[[], list[str]], deadline: float) -> None:
    while waiting := missing():
        if time.monotonic() > deadline:
            raise TimeoutError(f"{', '.join(waiting)} are still missing")
        time.sleep(2)


def _missing_facts(stack: Stack) -> list[str]:
    [[exists]] = stack.database("SELECT to_regclass('analysis.facts') IS NOT NULL")
    if not exists:
        return ["tables"]
    known = {name for (name,) in stack.database("SELECT name FROM analysis.facts")}
    return [name for name in FACTS if name not in known]


def _cases_without_answer(stack: Stack) -> list[str]:
    """Alerts that wait for answers, for a label, or for patterns that know their day.

    At the start, six weeks of cases arrive before the first patterns or soon after them. All of
    them must get their answers in the end, except those whose payment has left the lake.
    """
    [[first]] = stack.lake("SELECT min(event_date)::DATE FROM scored_payments").fetchall()
    [[unexplained, unlabelled, early]] = stack.database(
        """
        WITH cases AS (
            SELECT compared_until, (event_time - interval '4 hours')::date AS day
            FROM analysis.cases WHERE event_time >= %s
        )
        SELECT
            (SELECT count(DISTINCT payment_id) FROM alerts AS a
             WHERE event_time >= %s AND NOT EXISTS
                (SELECT FROM analysis.cases AS c WHERE c.payment_id = a.payment_id)),
            (SELECT count(*) FROM analysis.cases WHERE unusual IS NULL
                AND event_time > (SELECT max(event_time) FROM alerts) - interval '7 days'),
            (SELECT count(*) FROM cases WHERE coalesce(compared_until < day, true)
                AND day <= (SELECT last_day FROM analysis.facts WHERE name = 'patterns'))
        """,
        first,
        first,
    )
    waiting = {
        "cases without answers": unexplained,
        "open cases without a label": unlabelled,
        "comparisons with the patterns": early,
    }
    return [f"{number} {name}" for name, number in waiting.items() if number]


def _compare(stack: Stack, desk: httpx2.Client) -> dict[str, Any]:
    problems = []
    queue = _get(desk, "/api/queue", order="risk")
    listed = [one["payment_id"] for one in queue["cases"]]
    expected = [
        payment
        for (payment,) in stack.database(
            "SELECT payment_id FROM review_queue WHERE is_open"
            " ORDER BY fraud_probability DESC, expected_loss DESC, payment_id"
        )
    ]
    if queue["counts"]["all"] != len(expected):
        problems.append(f"{queue['counts']['all']} open cases in place of {len(expected)}")
    if set(listed) != set(expected[: len(listed)]):
        problems.append("The queue does not begin with the highest risk")
    stored = dict(
        stack.lake(
            "SELECT payment_id, fraud_probability FROM scored_payments"
            " WHERE list_contains($ids, payment_id)",
            ids=listed[:OPENED],
        ).fetchall()
    )
    for payment_id, probability in stored.items():
        problems += _problems_of_a_case(desk, payment_id, probability)
    last = listed[-1]
    decision = {"kind": "decision", "decision": "genuine", "seconds": 1}
    step = {"payment_id": last, "analyst": ANALYST, "content": decision}
    desk.post("/api/steps", json=step).raise_for_status()
    now = _get(desk, "/api/queue", order="risk")
    if now["counts"]["all"] != len(expected) - 1 or last in str(now["cases"]):
        problems.append("A decided case stays in the queue")
    decided = stack.database(
        "SELECT decision FROM reviews WHERE payment_id = %s AND analyst = %s", last, ANALYST
    )
    if decided != [("genuine",)]:
        problems.append(f"The decision is stored as {decided}")
    return {"open_cases": len(expected), "opened": len(stored), "problems": problems}


def _problems_of_a_case(desk: httpx2.Client, payment_id: str, probability: float) -> list[str]:
    """The reasons must add up to the score, and the same payment must get the same score."""
    case, problems = _get(desk, f"/api/cases/{payment_id}"), []
    score = case["score"]
    if abs(score["probability"] - probability) > 1e-4:
        problems.append(f"{payment_id} has {score['probability']} in place of {probability}")
    total = score["base"] + sum(one["points"] for one in case["details"])
    if abs(total - 100 * probability) > 0.5:
        problems.append(f"The reasons of {payment_id} add up to {total:.1f}%")
    amount = {"amount": case["values"]["amount"]}
    asked = {"values": case["values"], "changes": amount}
    answer = desk.post("/api/whatif", json=asked).raise_for_status().json()
    if abs(answer["probability"] - probability) > 1e-4:
        problems.append(f"{payment_id} gets {answer['probability']} without a change")
    if case["second"] is None or not case["versions"]:
        problems.append(f"{payment_id} has no second opinion")
    return problems


def _get(desk: httpx2.Client, path: str, **query: Any) -> Any:
    return desk.get(path, params=query).raise_for_status().json()
