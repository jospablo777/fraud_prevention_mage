"""Diagrams of single components: the web app, its colors, the simulator and the training."""

from __future__ import annotations

import json
import re
from pathlib import Path

from drawing import Drawing
from theme import Theme

ROOT = Path(__file__).resolve().parents[2]
MODEL = ROOT / "ml_and_experimentation/reports/model.json"
SCORECARD = ROOT / "fraud_prevention_pipeline/models/scorecard.json"
STYLE = ROOT / "web_kit/kit/base.css"


def watch(theme: Theme) -> Drawing:
    d = Drawing(
        1240,
        560,
        theme,
        "Model watch: pages in the browser, a server, three sources",
    )
    blue, gray = theme.blue, theme.gray

    d.card(20, 20, 470, 520)
    d.symbol("browser", 34, 32, 42, blue)
    d.text(86, 60, "In the browser", size=19, bold=True)
    d.text(474, 60, "JavaScript modules as they are", size=16, soft=True, anchor="end")
    groups = (
        ("Monitor", ("Overview", "Data", "Inputs", "Score", "Fraud found")),
        ("Simulated bank", ("How a day is made", "Changes", "Lessons", "A cardholder")),
    )
    for number, (title, pages) in enumerate(groups):
        x = 36 + number * 220
        d.card(x, 88, 208, 218, fill=theme.surface, radius=10)
        d.text(x + 16, 118, title, size=17, bold=True)
        d.lines(x + 16, 150, pages, size=17, step=30)
    d.card(36, 322, 428, 120, fill=theme.surface, radius=10)
    d.text(52, 352, "Web kit", size=17, bold=True)
    kit = (("plot.js", "charts"), ("ui.js", "cards, tables"), ("live.js", "address, news"))
    for number, (name, text) in enumerate(kit):
        d.text(52 + number * 140, 384, name, size=15, mono=True)
        d.text(52 + number * 140, 408, text, size=16, soft=True)
    d.text(36, 480, "Preact and htm, 7 kB", size=17)
    d.text(36, 506, "change only the parts of a page that are new", size=16, soft=True)

    d.arrow((490, 200), (584, 200), color=gray)
    d.arrow((590, 240), (496, 240), color=blue)
    asked = ["asks every", "few seconds"]
    d.lines(540, 166, asked, step=20, size=15, soft=True, anchor="middle")
    answer = ["JSON, or 304", "if nothing", "is new"]
    d.lines(540, 268, answer, step=20, size=15, soft=True, anchor="middle")

    d.card(590, 20, 330, 520)
    d.logo("fastapi", 606, 36, 32)
    d.text(650, 60, "Server", size=19, bold=True)
    d.text(904, 60, "app.py, store.py", size=15, mono=True, anchor="end")
    rows = (
        ("/api/monitor  /api/hours", "SQL over a connection that reads"),
        ("/api/service  /api/reports", "last runs, reports of Evidently"),
        ("/api/lab/…  /api/truth", "known requests, and all thefts"),
    )
    for row, (name, text) in enumerate(rows):
        y = 88 + row * 110
        d.card(606, y, 298, 92, fill=theme.surface, radius=10)
        d.text(620, y + 38, name, size=15, mono=True)
        d.text(620, y + 64, text, size=16, soft=True)
        d.arrow((904, y + 46), (974, y + 46), color=(blue, gray, gray)[row])
    d.text(606, 446, "Guards", size=17, bold=True)
    text = [
        "changes only from its own pages,",
        "scripts only from its own address,",
        "the report of Evidently in a sandbox",
    ]
    d.lines(606, 472, text, size=16, soft=True, step=23)

    targets = (
        ("postgresql", "PostgreSQL", "schema monitoring"),
        ("mageml", "", "the monitoring service"),
        ("fastapi", "Simulator", "changes, previews, people"),
    )
    for row, (logo, name, text) in enumerate(targets):
        y = 88 + row * 110
        d.card(980, y, 240, 92)
        d.logo(logo, 996, y + 14, 30)
        d.text(1040, y + 36, name, size=17, bold=True)
        d.text(996, y + 74, text, size=16, soft=True)
    d.card(980, 418, 240, 122, dashed=True)
    text = [
        "Without an address for",
        "the simulator, the four",
        "pages of the bank do",
        "not exist.",
    ]
    d.lines(996, 448, text, size=16, soft=True, step=24)
    return d


def bank_service(theme: Theme) -> Drawing:
    d = Drawing(
        1240,
        560,
        theme,
        "The simulator: a clock, a function that makes days, transactions",
    )
    blue, orange, gray = theme.blue, theme.orange, theme.gray

    d.card(20, 20, 250, 250)
    d.symbol("file-code", 34, 32, 40, blue)
    d.text(82, 60, "Start", size=19, bold=True)
    text = [
        "The settings and the",
        "scenario file describe",
        "the bank. The first",
        "payment fixes them.",
    ]
    d.lines(40, 104, text, size=17, soft=True)
    d.text(40, 226, "settings.py", size=15, mono=True)
    d.text(40, 250, "scenario.py", size=15, mono=True)

    d.card(20, 290, 250, 250)
    d.logo("fastapi", 38, 306, 30)
    d.text(82, 330, "Requests", size=19, bold=True)
    text = [
        "Speed, incidents and",
        "changes for the stream.",
        "Previews and people for",
        "the pages of the lab.",
    ]
    d.lines(40, 374, text, size=17, soft=True)
    d.text(40, 496, "api.py  lab.py", size=15, mono=True)
    d.text(40, 520, "studio.py", size=15, mono=True)

    d.card(330, 20, 570, 520)
    d.text(354, 54, "The service", size=19, bold=True)
    d.text(876, 54, "one process", size=16, soft=True, anchor="end")
    d.block(354, 80, 240, "clock", blue, "runner.py", "moves the clock")
    d.block(354, 200, 240, "calendar-dots", blue, "simulation.py", "makes a day")
    d.block(354, 320, 240, "tray", blue, "outbox.py", "sorts by time")
    d.block(354, 440, 240, "broadcast", blue, "publisher.py", "sends a batch")
    for y in (146, 266, 386):
        d.arrow((474, y), (474, y + 48), color=blue)
    d.arrow((270, 145), (324, 145), color=blue)
    d.arrow((270, 415), (324, 415), color=gray)
    parts = (
        ("credit-card", blue, "purchases.py", "who buys what"),
        ("detective", orange, "attacks.py", "who steals"),
        ("phone-call", gray, "reports.py", "who calls the bank"),
        ("link-break", gray, "faults.py", "what a shop forgets"),
    )
    d.card(630, 80, 246, 306, dashed=True, radius=12)
    d.text(646, 106, "a function of seed and day", size=16, soft=True)
    for row, (symbol, color, name, text) in enumerate(parts):
        d.symbol(symbol, 644, 122 + row * 64, 40, color)
        d.text(696, 140 + row * 64, name, size=15, mono=True)
        d.text(696, 162 + row * 64, text, size=16, soft=True)
    d.arrow((594, 233), (624, 233), color=blue, both=True, flow=False)
    text = [
        "The messages and the clock",
        "commit together. After a crash",
        "it goes on from the last commit.",
    ]
    d.lines(630, 444, text, size=16, soft=True, step=23)

    d.card(960, 20, 260, 520)
    d.logo("kafka", 976, 34, 38)
    d.text(1020, 61, "Kafka", size=19, bold=True)
    d.topic(984, 100, 196, "payments", blue)
    d.topic(984, 154, 196, "fraud-reports", gray)
    d.topic(984, 208, 196, "simulator-clock", gray)
    d.arrow((594, 473), (612, 473), (612, 516), (930, 516), (930, 173), (978, 173), color=blue)
    d.rule((984, 282), (1196, 282))
    text = [
        "The position of the",
        "stream score_payments.",
        "If it is 12 simulated hours",
        "behind, the clock waits.",
    ]
    d.lines(984, 316, text, size=17, soft=True)
    return d


def training(theme: Theme) -> Drawing:
    """The numbers come from the scorecard and the report of its training."""
    card = json.loads(SCORECARD.read_text())
    report = json.loads(MODEL.read_text())
    reviewed = report["labels"]["suspicious"] + report["labels"]["doubtful"]
    d = Drawing(1240, 486, theme, "How a scorecard is trained, and the four places that use it")
    blue, orange, gray = theme.blue, theme.orange, theme.gray

    d.card(20, 20, 1200, 170)
    d.text(44, 54, "make train", size=19, bold=True)
    payments = card["trained_on"]["payments"] / 1e6
    note = f"on {payments:.1f} million simulated payments of 35 days"
    d.text(1196, 54, note, size=16, soft=True, anchor="end")
    steps = (
        (44, 206, "calendar-dots", blue, "history.py", "features of 56 days"),
        (280, 202, "phone-call", orange, "labels.py", f"{reviewed} doubts settled"),
        (512, 196, "flask", blue, "recipes.py", "three candidates"),
        (738, 208, "gauge", blue, "evaluate.py", "14 days of test"),
        (976, 220, "table", blue, "export.py", "a table of points"),
    )
    for number, (x, width, symbol, color, name, text) in enumerate(steps):
        if number:
            before = steps[number - 1]
            d.arrow((before[0] + before[1], 118), (x - 6, 118), color=blue)
        d.block(x, 85, width, symbol, color, name, text)

    d.card(400, 238, 440, 78, line=blue)
    d.symbol("file-code", 416, 253, 48, blue)
    d.text(476, 272, "models/scorecard.json", size=17, mono=True)
    size = SCORECARD.stat().st_size / 1000
    note = f"{len(card['terms'])} tables of points, {size:.0f} kB, in Git"
    d.text(476, 298, note, size=16, soft=True)
    d.arrow((1086, 151), (1086, 277), (846, 277), color=blue)

    users = (
        ("waves", "The stream", ("scores every payment", "with it")),
        ("heartbeat", "The monitoring", ("compares with the days", "of its test")),
        ("streamlit", "The dashboard", ("shows its points to", "the analysts")),
        ("ruler", "The tests, make check", ("expect the same scores", "for the same payments")),
    )
    for number, (picture, name, text) in enumerate(users):
        x = 20 + number * 305
        d.card(x, 366, 285, 100)
        if picture == "streamlit":
            d.logo(picture, x + 16, 382, 30)
        else:
            d.symbol(picture, x + 12, 378, 40, gray)
        d.text(x + 60, 403, name, size=17, bold=True)
        d.lines(x + 16, 432, text, size=16, soft=True, step=22)
        middle = x + 142
        d.arrow((620, 316), (620, 340), (middle, 340), (middle, 360), color=gray, flow=False)
    return d


def colors(theme: Theme) -> Drawing:
    """The style sheet has the light colors first and the dark ones last."""
    d = Drawing(1240, 232, theme, "The colors of the two web apps and what each one means")
    found = re.findall(r"--([a-z-]+): (#[0-9a-f]{6});", STYLE.read_text())
    values = dict(found if theme.name == "dark" else reversed(found))
    meanings = (
        ("gray", ("usual, and what", "was there before")),
        ("blue", ("measured now,", "or selected")),
        ("orange", ("fraud and alerts",)),
        ("green", ("low risk,", "or lowers it")),
        ("watch", ("medium risk,", "or a change")),
        ("alarm", ("high risk, or", "needs attention")),
        ("violet", ("unusual, which is", "no level of risk")),
    )
    for number, (name, meaning) in enumerate(meanings):
        x = 20 + number * 173
        d.card(x, 20, 162, 192)
        d.bar(x + 12, 32, 138, 54, values[name], radius=8)
        d.text(x + 14, 114, f"--{name}", size=15, mono=True)
        d.text(x + 14, 137, values[name], size=15, mono=True, soft=True)
        d.lines(x + 14, 168, meaning, size=16, step=21)
    return d


DIAGRAMS = (watch, colors, bank_service, training)
