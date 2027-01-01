"""Diagrams of the case analysis and of the Case desk."""

from __future__ import annotations

import gzip
import json
from functools import cache
from pathlib import Path
from typing import Any

from drawing import Drawing
from theme import Theme

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / "case_desk/tests/example.json.gz"


@cache
def _example() -> dict[str, Any]:
    """The open alert with the largest expected loss, among those that the tests show."""
    rows = json.loads(gzip.decompress(EXAMPLE.read_bytes()))
    alerts = {row["payment_id"]: row for row in rows["alerts"] if row["detector"] == "model"}
    answers = {row["payment_id"]: row for row in rows["analysis.cases"]}
    facts = {row["name"]: row["content"] for row in rows["analysis.facts"]}
    known = alerts.keys() & answers.keys()
    alert = max((alerts[name] for name in known), key=lambda row: row["expected_loss"])
    answer = answers[alert["payment_id"]]
    groups = {group["number"]: group["name"] for group in facts["patterns"]["groups"]}
    return {"alert": alert, "answer": answer, "pattern": groups.get(answer["pattern"])}


def case_analysis(theme: Theme) -> Drawing:
    d = Drawing(
        1240, 978, theme, "The four pipelines of the case analysis, and what they say of an alert"
    )
    blue, orange, gray, violet = theme.blue, theme.orange, theme.gray, theme.violet
    example = _example()
    alert, answer = example["alert"], example["answer"]
    if not answer["unusual"]["label"] or example["pattern"] is None:
        raise ValueError("The texts of this figure are about an unusual payment with a pattern")

    d.card(20, 20, 1200, 450)
    d.text(44, 54, "explain_cases", size=19, bold=True)
    d.text(1196, 54, "every minute, if an alert waits", size=16, soft=True, anchor="end")
    rows = [133 + 73 * row for row in range(5)]  # middle of each view
    first, last = sum(rows[:4]) / 4, rows[4]
    d.logo("postgresql", 70, 104, 46)
    d.text(128, 134, "new alerts", size=16)
    d.arrow((93, 158), (93, first - 39), color=orange)
    d.block(44, first - 33, 226, "bell-ringing", orange, "alerts_to_explain", "up to 4,000 at once")
    d.arrow((93, first + 33), (93, last - 39), color=gray, flow=False)
    d.block(44, last - 33, 226, "folders", gray, "closed_cases", "older than a week")

    goods = alert["category"].replace("_", " ")
    seen = f"Five more views of an alert, here €{alert['amount']:,.0f} for {goods}"
    seen += f", {alert['channel']} in {alert['city']}, with a score of"
    d.text(338, 88, f"{seen} {alert['fraud_probability']:.0%}", size=16, soft=True)
    views = (
        ("diamond", violet, "label_unusual", "How rare is it among 14 days of payments?"),
        ("tree-structure", blue, "ask_second_opinion", "What do boosted trees say?"),
        ("stack", blue, "ask_versions", "Do eight other trainings agree?"),
        ("shapes", orange, "match_pattern", "Which kind of fraud is it like?"),
        ("folders", blue, "find_similar", "How did the closest closed cases end?"),
    )
    for y, view in zip(rows, views, strict=True):
        if y == last:
            d.arrow((270, y), (328, y), color=gray, flow=False)
        else:
            d.arrow((270, first), (300, first), (300, y), (328, y), color=gray, flow=False)
        d.block(334, y - 33, 370, *view)
        d.rule((704, y), (722, y))
        d.card(722, y - 25, 290, 50, fill="none", line=violet if y == rows[0] else None, radius=25)
        d.rule((1012, y), (1030, y))
    d.rule((1030, rows[0]), (1030, last))

    similar, second = answer["similar_cases"], answer["second_opinion"]["probability"]
    d.text(867, rows[0] + 5, f"rarer than {answer['unusual']['rank']:.1%}", anchor="middle")
    d.dot(842, rows[1], 7, _color(theme, second))
    d.text(858, rows[1] + 5, f"{second:.0%}")
    versions = sorted(answer["versions"])
    for number, one in enumerate(versions):
        d.dot(754 + number * 15, rows[2], 6.5, _color(theme, one))
    d.text(886, rows[2] + 5, f"{versions[0]:.0%} to {versions[-1]:.0%}")
    d.text(867, rows[3] + 5, example["pattern"], anchor="middle")
    for number in range(similar["count"]):
        color = orange if number < similar["fraud"] else gray
        d.dot(744 + number % 10 * 11, last - 5.5 + number // 10 * 11, 4.5, color)
    d.text(856, last + 5, f"{similar['fraud']} of {similar['count']} were fraud", size=16)

    middle = rows[2]
    d.arrow((1030, middle), (1042, middle), color=blue, flow=False)
    d.block(1044, middle - 33, 160, "table", blue, "save_cases", "a row each")
    d.logo("postgresql", 1100, 372, 46)
    d.arrow((1124, middle + 33), (1124, 366), color=blue)
    d.text(1124, 442, "analysis.cases", size=15, mono=True, anchor="middle")

    lanes = (
        (
            "learn_usual",
            "14 days, 100,000 payments",
            (
                ("diamond", violet, "fit_usual", "an isolation forest, 1,000 trees"),
                ("chart-bar", blue, "count_values", "how often each value occurs"),
                ("magnifying-glass", violet, "unusual_without_alert", "what nobody asked about"),
            ),
        ),
        (
            "find_patterns",
            "28 days, all reported fraud",
            (
                ("shapes", orange, "group_frauds", "six kinds, and which ones grow"),
                ("funnel", orange, "suggest_rules", "three questions, tested on later days"),
            ),
        ),
        (
            "describe_model",
            "28 days, 60,000 payments",
            (
                ("folders", blue, "track_record", "how alerts like this one ended"),
                ("calendar-dots", blue, "weekly_results", "found and missed, by week"),
                ("ruler", blue, "measure_importance", "seven measures, two models"),
                ("trend-up", blue, "describe_effects", "what each value does"),
                ("list-checks", blue, "find_rules_of_thumb", "short rules, counted on later days"),
            ),
        ),
    )
    for number, (title, note, blocks) in enumerate(lanes):
        x = 20 + number * 407
        d.card(x, 490, 386, 98 + 74 * max(3, len(blocks)))
        d.text(x + 24, 524, title, size=19, bold=True)
        d.text(x + 24, 550, note, size=16, soft=True)
        d.symbol("stack", x + 322, 502, 44, blue)
        for row, block in enumerate(blocks):
            d.block(x + 24, 572 + row * 74, 338, *block)
    for number, question in enumerate(("worth a review", "sure", "missed")):
        x, width = ((451, 130), (590, 78), (677, 112))[number]
        d.card(x, 732, width, 40, fill="none", radius=20)
        d.text(x + width / 2, 757, question, size=15, soft=True, anchor="middle")

    d.card(20, 830, 793, 128, dashed=True)
    d.symbol("traffic-signal", 44, 858, 72, blue)
    d.text(136, 865, "The Case desk reads the tables", size=19, bold=True)
    text = [
        "These three learn once after each day of the bank. Without the case analysis the",
        "Case desk still has the cases, the score, its reasons and every what-if. Only the",
        "five other views and the page about patterns miss what is new.",
    ]
    d.lines(136, 893, text, size=16, soft=True)
    return d


def desk(theme: Theme) -> Drawing:
    d = Drawing(1240, 660, theme, "The Case desk: pages in the browser, a server, three sources")
    blue, orange, gray = theme.blue, theme.orange, theme.gray

    d.card(20, 20, 470, 620)
    d.symbol("browser", 34, 32, 42, blue)
    d.text(86, 60, "In the browser", size=19, bold=True)
    d.text(474, 60, "JavaScript modules as they are", size=16, soft=True, anchor="end")
    pages = (
        ("traffic-signal", "Cases", "which one comes first, why, and what if"),
        ("shapes", "Patterns", "kinds of fraud, and rules to try out"),
        ("scales", "The model", "what it relies on, and its limits"),
        ("ruler", "For specialists", "how each number is made"),
        ("graduation-cap", "Practice", "decide, then see how the case ended"),
    )
    for row, (symbol, name, text) in enumerate(pages):
        y = 84 + row * 74
        d.card(36, y, 438, 64, fill=theme.surface, radius=10)
        d.symbol(symbol, 48, y + 11, 42, blue)
        d.text(104, y + 28, name, size=17, bold=True)
        d.text(104, y + 50, text, size=16, soft=True)
    d.card(36, 462, 438, 96, fill=theme.surface, radius=10)
    d.text(52, 490, "Web kit, shared with Model watch", size=17, bold=True)
    kit = (("plot.js", "charts"), ("ui.js", "cards, tables"), ("live.js", "address, news"))
    for number, (name, text) in enumerate(kit):
        d.text(52 + number * 145, 516, name, size=15, mono=True)
        d.text(52 + number * 145, 540, text, size=16, soft=True)
    d.text(36, 592, "The address names the case, so a colleague can open it.", size=16, soft=True)
    d.text(36, 616, "The analyst's name and the order stay in the browser.", size=16, soft=True)

    d.arrow((490, 250), (584, 250), color=gray)
    d.arrow((590, 290), (496, 290), color=blue)
    d.lines(540, 216, ["questions", "and decisions"], step=20, size=15, soft=True, anchor="middle")
    answer = ["JSON, or 304", "if nothing", "is new"]
    d.lines(540, 318, answer, step=20, size=15, soft=True, anchor="middle")

    d.card(590, 20, 330, 620)
    d.logo("fastapi", 606, 36, 32)
    d.text(650, 60, "Server", size=19, bold=True)
    d.text(904, 60, "one process", size=16, soft=True, anchor="end")
    rows = (
        ("/api/queue  /api/facts/…", "open cases, patterns, results", blue),
        ("/api/steps  /api/practice", "decisions, notes and answers", orange),
        ("/api/cases/…", "the score, its reasons, five views", blue),
        ("/api/whatif/…", "curves, smallest changes, a map", blue),
        ("/api/cases/…/around", "the card, its device, the shop", blue),
        ("/api/rules/test", "a rule on all stored days", blue),
    )
    for row, (name, text, color) in enumerate(rows):
        y = 84 + row * 91
        d.card(606, y, 298, 78, fill=theme.surface, radius=10)
        d.text(620, y + 32, name, size=15, mono=True)
        d.text(620, y + 58, text, size=16, soft=True)
        d.arrow((904, y + 39), (974, y + 39), color=color, both=color == orange)

    targets = (
        ("PostgreSQL", ("alerts, reports, reviews,", "schemas analysis and desk")),
        ("The model", ("the scorecard and its", "eight versions, as files")),
        ("Delta Lake", ("30 days of payments,", "read with SQL by DuckDB")),
    )
    for row, (name, text) in enumerate(targets):
        y = 84 + row * 182
        d.card(980, y, 240, 169)
        if name == "PostgreSQL":
            d.logo("postgresql", 998, y + 18, 42)
        elif name == "The model":
            d.symbol("scales", 994, y + 14, 48, blue)
        else:
            d.symbol("stack", 994, y + 14, 48, blue)
            d.logo("duckdb", 1170, y + 22, 34)
        d.text(1056, y + 47, name, size=18, bold=True)
        d.lines(998, y + 100, text, size=16, soft=True, step=24)
    return d


def _color(theme: Theme, probability: float) -> str:
    """The lamp of the level, as in `risk.py`."""
    return theme.red if probability >= 0.5 else theme.amber if probability >= 0.05 else theme.green


DIAGRAMS = (case_analysis, desk)
