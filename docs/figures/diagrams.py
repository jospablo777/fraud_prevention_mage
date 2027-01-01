# /// script
# requires-python = ">=3.12"
# ///
"""Draws the diagrams of the documentation: `uv run docs/figures/diagrams.py`."""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from itertools import pairwise
from math import exp, log10
from pathlib import Path
from random import Random

import architecture_diagrams
import case_diagrams
import component_diagrams
import monitoring_diagrams
from drawing import Drawing, Point
from theme import IMAGES, THEMES, Theme

ROOT = Path(__file__).resolve().parents[2]
CALIBRATION = ROOT / "data_synthesizer/src/data_synthesizer/calibration.json"
EXAMPLE = ROOT / "ml_and_experimentation/reports/example.json"


def system(theme: Theme) -> Drawing:
    d = Drawing(
        1240,
        1016,
        theme,
        "The system: a simulated bank, Kafka, three services, two stores and three web apps",
    )
    blue, orange, green, gray = theme.blue, theme.orange, theme.green, theme.gray

    d.card(20, 20, 280, 340)
    d.logo("fastapi", 40, 38, 30)
    d.text(80, 61, "Simulated bank", size=22, bold=True)
    d.symbol("bank", 98, 80, 124, blue)
    d.symbol("users-three", 38, 198, 72, blue)
    d.symbol("credit-card", 127, 200, 68, blue)
    d.symbol("detective", 210, 198, 72, orange)
    story = ["20,000 cards pay in shops", "and online. Fraudsters use", "some of them."]
    d.lines(160, 296, story, size=18, soft=True, anchor="middle")

    d.card(410, 20, 240, 340)
    d.logo("kafka", 426, 34, 38)
    d.text(470, 61, "Kafka", size=22, bold=True)
    topics = (
        ("payments", blue),
        ("fraud-reports", gray),
        ("scored-payments", blue),
        ("device-payments", green),
        ("fraud-alerts", orange),
        ("refused-payments", gray),
    )
    for row, (name, color) in enumerate(topics):
        d.topic(434, 84 + row * 45, 184, name, color)

    d.card(760, 20, 460, 340)
    d.logo("mageml", 780, 34, 36)
    d.text(1200, 60, "scoring: five streams", size=17, soft=True, anchor="end")
    steps = (
        ("user", blue, "Compare", ("each payment with", "the past of its card")),
        ("scales", orange, "Score", ("the risk, and", "give the reasons")),
        ("device-mobile", green, "Watch devices", ("for bots that try", "many card numbers")),
        ("stack", blue, "Store", ("every result", "exactly once")),
    )
    _steps(d, steps, 92)
    d.rule((780, 298), (1200, 298))
    d.symbol("flask", 780, 309, 38, gray)
    d.text(830, 334, "The scorecard is trained offline, on simulated days", size=16, soft=True)

    d.arrow((300, 130), (404, 130), color=blue)
    d.text(352, 116, "payments", size=16, soft=True, anchor="middle")
    d.arrow((300, 200), (404, 200), color=gray)
    d.text(352, 186, "reports", size=16, soft=True, anchor="middle")
    d.arrow((650, 130), (754, 130), color=blue)
    d.arrow((760, 220), (656, 220), color=orange)
    d.text(705, 206, "scores", size=16, soft=True, anchor="middle")
    d.text(705, 248, "alerts", size=16, soft=True, anchor="middle")

    # The stores stand in the middle. Everything below the streams reads them.
    d.card(400, 450, 440, 226, dashed=True, fill="none", radius=22)
    d.card(412, 462, 202, 202)
    d.symbol("stack", 478, 476, 70, blue)
    d.text(513, 574, "Delta Lake", size=20, bold=True, anchor="middle")
    text = ["every payment with its", "score and its features"]
    d.lines(513, 604, text, size=17, soft=True, anchor="middle")
    d.card(626, 462, 202, 202)
    d.logo("postgresql", 695, 478, 64)
    d.text(727, 574, "PostgreSQL", size=20, bold=True, anchor="middle")
    text = ["alerts, decisions, and", "what the services find"]
    d.lines(727, 604, text, size=17, soft=True, anchor="middle")
    d.arrow((784, 360), (784, 394), (513, 394), (513, 456), color=blue)
    d.arrow((818, 360), (818, 424), (727, 424), (727, 456), color=orange)

    d.card(20, 456, 310, 214)
    d.symbol("heartbeat", 32, 464, 44, blue)
    d.text(82, 494, "Model watch", size=20, bold=True)
    d.text(314, 494, "model owner", size=16, soft=True, anchor="end")
    _small_verdicts(d, 40, 522)
    d.arrow((400, 563), (336, 563), color=gray)
    d.text(367, 549, "verdicts", size=15, soft=True, anchor="middle")

    d.card(910, 456, 310, 214)
    d.logo("streamlit", 928, 470, 34)
    d.text(970, 494, "Dashboard", size=20, bold=True)
    d.text(1204, 494, "the bank, live", size=16, soft=True, anchor="end")
    _small_dashboard(d, 930, 518)
    d.arrow((840, 563), (904, 563), color=blue)
    d.logo("duckdb", 858, 514, 32)

    # What people decide goes back into the system.
    d.arrow((160, 456), (160, 366), color=gray, flow=False, dashed=True)
    d.lines(174, 404, ["drift and faults, by", "hand or from a file"], step=20, size=16, soft=True)
    d.arrow((1064, 456), (1064, 366), color=gray, flow=False, dashed=True)
    d.text(1050, 414, "limit for alerts", size=16, soft=True, anchor="end")

    d.card(20, 772, 310, 224)
    d.logo("mageml", 36, 784, 32)
    d.text(314, 808, "monitoring", size=17, soft=True, anchor="end")
    checks = (
        ("tray", blue, "Is the data whole?"),
        ("sliders-horizontal", blue, "Did the inputs move?"),
        ("gauge", blue, "Is the scorecard still good?"),
        ("phone-call", orange, "Do the reports agree?"),
        ("bell-ringing", orange, "Who has to know?"),
    )
    _questions(d, checks, 36, 828)
    way = (430, 676), (430, 726), (175, 726), (175, 766)
    d.arrow(*way, color=blue, both=True)
    d.text(302, 714, "after each day", size=16, soft=True, anchor="middle")

    d.card(910, 772, 310, 224)
    d.logo("mageml", 926, 784, 32)
    d.text(1204, 808, "case analysis", size=17, soft=True, anchor="end")
    views = (
        ("diamond", theme.violet, "Is the payment unusual?"),
        ("tree-structure", blue, "What does a second model say?"),
        ("stack", blue, "Do eight versions agree?"),
        ("folders", blue, "How did similar cases end?"),
        ("shapes", orange, "Which kind of fraud is it?"),
    )
    _questions(d, views, 926, 828)
    way = (810, 676), (810, 726), (1065, 726), (1065, 766)
    d.arrow(*way, color=blue, both=True)
    d.text(938, 714, "after each alert", size=16, soft=True, anchor="middle")

    d.card(400, 772, 440, 224, line=blue)
    d.symbol("traffic-signal", 412, 780, 42, blue)
    d.text(460, 808, "Case desk", size=20, bold=True)
    d.text(824, 808, "for fraud analysts", size=17, soft=True, anchor="end")
    _small_case(d, 416, 830)
    d.arrow((560, 676), (560, 766), color=blue)
    d.text(548, 726, "cases", size=16, soft=True, anchor="end")
    d.arrow((680, 772), (680, 682), color=orange)
    d.text(692, 726, "decisions", size=16, soft=True)
    return d


def _questions(d: Drawing, rows: Sequence[tuple[str, str, str]], x: float, top: float) -> None:
    """What a service asks, one question per line."""
    for number, (symbol, color, text) in enumerate(rows):
        y = top + number * 32
        d.symbol(symbol, x, y, 26, color)
        d.text(x + 38, y + 19, text, size=16)


def _steps(d: Drawing, steps: Sequence[tuple], top: float) -> None:
    """What a service does, two steps in a row."""
    for number, (symbol, color, title, text) in enumerate(steps):
        x, y = 780 + number % 2 * 232, top + number // 2 * 104
        d.symbol(symbol, x, y, 54, color)
        d.text(x + 62, y + 20, title, size=19, bold=True)
        d.lines(x + 62, y + 44, text, size=17, soft=True, step=22)


def _small_verdicts(d: Drawing, x: float, y: float) -> None:
    """Four questions over fourteen days, and the last days have a problem."""
    theme = d.theme
    for row in range(4):
        d.card(x, y + row * 33, 270, 26, fill=theme.surface, radius=6)
        d.bar(x + 10, y + row * 33 + 9, (58, 46, 40, 64)[row], 8, theme.soft)
        for day in range(14):
            trouble = row == 3 and day > 9
            d.dot(
                x + 96 + day * 12.4,
                y + row * 33 + 13,
                5,
                theme.orange if trouble else theme.line,
            )


def _small_dashboard(d: Drawing, x: float, y: float) -> None:
    """A page in miniature: numbers, a line and bars."""
    theme = d.theme
    for number, width in enumerate((52, 38, 46)):
        d.card(x + number * 92, y, 84, 36, fill=theme.surface, radius=6)
        d.bar(x + number * 92 + 10, y + 14, width, 8, theme.soft)
    d.card(x, y + 46, 176, 86, fill=theme.surface, radius=6)
    points = (0, 34), (22, 22), (44, 26), (66, 12), (88, 18), (110, 6), (132, 14), (156, 2)
    d.curve([(x + 10 + across, y + 62 + down * 1.4) for across, down in points], theme.blue)
    d.card(x + 184, y + 46, 86, 86, fill=theme.surface, radius=6)
    for number, height in enumerate((22, 40, 14, 58, 30)):
        d.bar(x + 194 + number * 14, y + 122 - height, 9, height, theme.orange)


def _small_case(d: Drawing, x: float, y: float) -> None:
    """A page in miniature: cases in order, a traffic light, and bars to both sides of zero."""
    theme = d.theme
    levels = (theme.red, theme.red, theme.red, theme.amber, theme.amber, theme.green)
    for row, color in enumerate(levels):
        d.card(x, y + row * 25, 122, 21, fill=theme.surface, radius=6)
        d.dot(x + 13, y + row * 25 + 10.5, 5, color)
        d.bar(x + 26, y + row * 25 + 7, (56, 70, 48, 62, 40, 54)[row], 7, theme.soft)
    d.card(x + 132, y, 276, 146, fill=theme.surface, radius=6)
    _light(d, x + 144, y + 12, 0.98)
    d.text(x + 182, y + 44, "98%", size=30, bold=True)
    for row, (length, name) in enumerate(((62, 34), (44, 42), (30, 26), (-22, 38), (-12, 30))):
        middle = y + 17 + row * 16
        d.bar(x + 256, middle, name, 7, theme.line)
        d.bar(
            x + 330 + min(length, 0),
            middle,
            abs(length),
            8,
            theme.red if length > 0 else theme.green,
        )
    d.rule((x + 330, y + 10), (x + 330, y + 94))
    colors = theme.violet, theme.red, theme.red, theme.orange, theme.gray
    for place, color in enumerate(colors):
        left = x + 144 + place * 51.5
        d.card(left, y + 104, 46, 30, radius=6)
        d.dot(left + 11, y + 119, 4.5, color)
        d.bar(left + 20, y + 116, (18, 14, 19, 12, 16)[place], 6, theme.soft)


def streams(theme: Theme) -> Drawing:
    d = Drawing(1240, 770, theme, "The five streams of the service with their topics and stores")
    blue, orange, green, gray = theme.blue, theme.orange, theme.green, theme.gray

    d.card(20, 20, 1200, 400)
    d.text(44, 54, "score_payments", size=19, bold=True)
    d.text(1196, 54, "results and position commit together", size=16, soft=True, anchor="end")
    rows = 105, 195, 285, 375  # middle of each output

    d.topic(44, rows[1] - 19, 106, "payments", blue)
    d.arrow((159, rows[1]), (194, rows[1]), color=blue)
    d.block(200, rows[1] - 33, 224, "user", blue, "card_features", "compares with the past")
    d.arrow((424, rows[1]), (454, rows[1]), color=blue)
    d.block(460, rows[1] - 33, 214, "scales", blue, "score_payments", "adds the probability")

    d.card(200, 250, 170, 48, dashed=True, radius=10)
    d.symbol("database", 210, 258, 32, blue)
    d.text(250, 280, "a profile per card", size=15, soft=True)
    d.rule((285, 228), (285, 250), dashed=True)
    d.card(460, 250, 214, 48, dashed=True, radius=10)
    d.symbol("table", 470, 258, 32, blue)
    d.text(510, 280, "tables of points", size=15, soft=True)
    d.rule((567, 228), (567, 250), dashed=True)
    d.arrow((567, 112), (567, 156), color=gray, flow=False, dashed=True, width=2)
    d.text(567, 100, "cost of a review, set by analysts", size=15, soft=True, anchor="middle")

    outputs = (
        ("scored-payments", blue, None),
        ("fraud-alerts", orange, ("bell-ringing", "model_alerts", "gives the reasons")),
        ("device-payments", green, ("device-mobile", "payments_by_device", "key: the device")),
        ("refused-payments", gray, ("x-circle", "refused_payments", "says what is wrong")),
    )
    for y, (name, color, step) in zip(rows, outputs, strict=True):
        end = 994 if step is None else 724
        if name == "refused-payments":
            d.arrow((398, 228), (398, y), (end, y), color=color)
        elif y == rows[1]:
            d.arrow((674, y), (end, y), color=color)
        else:
            d.arrow((674, rows[1]), (698, rows[1]), (698, y), (end, y), color=color)
        if step is not None:
            d.block(730, y - 33, 230, step[0], color, *step[1:])
            d.arrow((960, y), (994, y), color=color)
        d.topic(1004, y - 19, 184, name, color)

    streams = (
        ("detect_card_testing", "remembers the last day of each device", "device-payments", green),
        ("archive_scores", "a commit every 5 seconds", "scored-payments", blue),
        ("store_alerts", "a repeated alert changes nothing", "fraud-alerts", orange),
        ("store_reports", "broken ones go to refused-reports", "fraud-reports", gray),
    )
    steps = (
        (192, "robot", orange, "card_testing", "4 cards in an hour"),
        (232, "table", blue, "scored_to_lake", "adds the rows"),
        (232, "bell-ringing", orange, "alerts_to_postgres", "a row per alert"),
        (222, "phone-call", gray, "check_reports", "takes four fields"),
    )
    for number, (stream, step) in enumerate(zip(streams, steps, strict=True)):
        title, note, topic, color = stream
        width, symbol, end, block, text = step
        x, y = 20 + number % 2 * 610, 440 + number // 2 * 165
        middle = y + 92
        d.card(x, y, 590, 145)
        d.text(x + 24, y + 34, title, size=19, bold=True)
        d.text(x + 566, y + 34, note, size=16, soft=True, anchor="end")
        d.topic(x + 34, middle - 19, 146, topic, color)
        d.arrow((x + 189, middle), (x + 217, middle), color=color)
        d.block(x + 223, middle - 33, width, symbol, end, block, text)
        target = x + 223 + width
        d.arrow((target, middle), (target + 28, middle), color=end)
        if title == "detect_card_testing":
            d.topic(target + 38, middle - 19, 118, "fraud-alerts", orange)
        elif title == "archive_scores":
            d.symbol("stack", target + 38, middle - 37, 50, blue)
            d.text(target + 63, middle + 32, "Delta Lake", size=15, anchor="middle")
        else:
            d.logo("postgresql", target + 38, middle - 28, 56)
    return d


def simulator(theme: Theme) -> Drawing:
    d = Drawing(1240, 640, theme, "How the simulated payments are made, from real ones to Kafka")
    blue, orange, gray = theme.blue, theme.orange, theme.gray
    measured = json.loads(CALIBRATION.read_text())

    d.card(20, 20, 400, 330)
    d.symbol("file-csv", 36, 32, 42, blue)
    d.text(88, 52, "Measured on real payments", size=19, bold=True)
    d.text(88, 74, "two days of 2013, 283,726 payments", size=16, soft=True)
    tiles = (("Hours", ""), ("Amounts", ""), ("Bursts", "±18% for 40 s"), ("Attacks", ""))
    for number, (title, note) in enumerate(tiles):
        x, y = 36 + number % 2 * 188, 92 + number // 2 * 124
        d.card(x, y, 180, 114, fill=theme.surface, radius=10)
        d.text(x + 12, y + 24, title, size=15, bold=True)
        d.text(x + 168, y + 24, note, size=14, soft=True, anchor="end")
    for name, color in (("rhythm", blue), ("fraud_rhythm", orange)):
        rates = measured[name]
        d.curve(_fit([(n, rate) for n, rate in enumerate(rates)], (48, 128, 156, 66)), color, 2)
    amounts = [log10(max(cents, 10)) for cents in measured["amounts_cents"][::100]]
    counts = [0] * 22
    for low, high in pairwise(amounts):
        for bucket in range(22):
            begin, end = 1 + bucket * 4.5 / 22, 1 + (bucket + 1) * 4.5 / 22
            covered = max(0.0, min(high, end) - max(low, begin))
            counts[bucket] += covered / (high - low) if high > low else begin <= low < end
    tallest = max(counts)
    for bucket, count in enumerate(counts):
        height = 66 * count / tallest
        d.bar(236 + bucket * 7.1, 196 - height, 5.6, height, blue)
    keep, deviation = exp(-1 / 4), measured["burst_deviation"]
    dice, level, burst = Random(5), 0.0, []
    for step in range(90):
        level = keep * level + deviation * (1 - keep**2) ** 0.5 * dice.gauss(0, 1)
        burst.append((step, level))
    d.curve(_fit(burst, (48, 256, 156, 58)), blue, 2)
    longest = sorted(measured["attacks"], key=len, reverse=True)
    for row, attack in enumerate([longest[0], longest[2], longest[5], longest[9], longest[14]]):
        at = 0.0
        d.rule((236, 262 + row * 13), (392, 262 + row * 13))
        for gap, cents in attack:
            at += gap
            size = 2.2 + log10(max(cents, 10)) * 0.9
            d.dot(238 + 150 * min(1, log10(1 + at / 60) / 3), 262 + row * 13, size, orange)

    d.card(20, 370, 400, 250)
    d.symbol("sliders-horizontal", 36, 382, 42, gray)
    d.text(88, 402, "Assumed", size=19, bold=True)
    d.text(88, 424, "what the data set does not tell", size=16, soft=True)
    facts = (
        ("users-three", "20,000 cardholders with habits"),
        ("storefront", "3,076 shops in 38 cities"),
        ("device-mobile", "phones, laptops and trips"),
        ("detective", "six ways to commit fraud"),
        ("clock", "how late a victim calls the bank"),
    )
    for row, (symbol, text) in enumerate(facts):
        color = orange if symbol == "detective" else blue
        d.symbol(symbol, 40, 440 + row * 34, 30, color)
        d.text(88, 461 + row * 34, text, size=17)

    d.card(480, 20, 340, 600)
    d.symbol("calendar-dots", 496, 32, 42, blue)
    d.text(548, 52, "One day", size=19, bold=True)
    d.text(548, 74, "always the same for a seed", size=16, soft=True)
    parts = (
        (
            ("credit-card", blue, "Purchases"),
            (
                "46,000 on average. People go out",
                "at their hours, to shops they",
                "know, and pay what people pay.",
            ),
        ),
        (
            ("detective", orange, "Attacks"),
            (
                "About 50. Each one replays the",
                "gaps and amounts of a real",
                "attack, in one of the schemes.",
            ),
        ),
        (
            ("phone-call", gray, "Reports"),
            (
                "Five in six victims call the bank.",
                "Seven in ten calls come within a",
                "day, some after weeks.",
            ),
        ),
    )
    for row, ((symbol, color, title), text) in enumerate(parts):
        y = 96 + row * 174
        d.card(496, y, 308, 160, fill=theme.surface, radius=10)
        d.symbol(symbol, 508, y + 12, 46, color)
        d.text(566, y + 42, title, size=18, bold=True)
        d.lines(512, y + 84, text, size=17, soft=True)

    d.arrow((420, 185), (474, 185), color=blue)
    d.arrow((420, 495), (474, 495), color=gray)

    d.card(880, 20, 340, 330)
    d.logo("kafka", 896, 34, 38)
    d.text(940, 52, "The live stream", size=19, bold=True)
    d.text(940, 74, "from day 56 on, at any speed", size=16, soft=True)
    d.topic(910, 100, 220, "payments", blue)
    d.topic(910, 150, 220, "fraud-reports", gray)
    d.topic(910, 200, 220, "simulator-clock", gray)
    d.lines(
        898,
        268,
        [
            "A transaction holds a batch and the",
            "clock. After a crash nothing is",
            "missing and nothing comes twice.",
        ],
        size=17,
        soft=True,
    )
    d.arrow((820, 185), (874, 185), color=blue)

    d.card(880, 370, 340, 250)
    d.symbol("flask", 894, 382, 44, orange)
    d.text(948, 402, "The training", size=19, bold=True)
    d.text(948, 424, "days 0 to 55, without Kafka", size=16, soft=True)
    d.lines(
        898,
        470,
        [
            "It calls the same function for the",
            "same days. So the model learns",
            "from the bank that the stream",
            "shows, and tests can compute what",
            "the stores must hold.",
        ],
        size=17,
        soft=True,
    )
    d.arrow((820, 495), (874, 495), color=orange)
    return d


def timeline(theme: Theme) -> Drawing:
    d = Drawing(1240, 250, theme, "What the training and the stream use of the simulated days")
    blue, orange, gray = theme.blue, theme.orange, theme.gray

    def x(day: float) -> float:
        return round(40 + day * 1160 / 70, 1)

    parts = (
        (0, 35, blue, 0.26, "Training", "35 days, the first ones with empty profiles"),
        (35, 42, blue, 0.14, "Validation", "a week"),
        (42, 56, gray, 0.2, "Test", "not seen in training"),
        (56, 70, orange, 0.2, "Live", "one day after another"),
    )
    for begin, end, color, tint, title, note in parts:
        d.band(x(begin), 86, x(end) - x(begin) - 3, 62, color, tint)
        middle = (x(begin) + x(end)) / 2
        d.text(middle, 114, title, size=18, bold=True, anchor="middle")
        d.text(middle, 136, note, size=14.5, soft=True, anchor="middle")
    for day in range(0, 71, 7):
        d.rule((x(day), 154), (x(day), 162))
        d.text(x(day), 180, str(day), size=15, soft=True, anchor="middle")
    d.text(x(0) - 5, 206, "Day of the simulation", size=15, soft=True)
    d.span(x(14), x(56) - 3, 50, orange)
    replay = "The stack publishes days 14 to 55 at once when it starts, to fill the profiles"
    d.text((x(14) + x(56)) / 2, 34, replay, size=16, anchor="middle")
    d.symbol("phone-call", x(56) - 16, 190, 32, orange)
    d.text(
        x(56) - 26,
        212,
        "Labels: the frauds reported until day 56",
        size=15,
        soft=True,
        anchor="end",
    )
    return d


def payment(theme: Theme) -> Drawing:
    d = Drawing(1240, 810, theme, "One payment from its message to the alert, with its numbers")
    blue, orange = theme.blue, theme.orange
    story = json.loads(EXAMPLE.read_text())
    step = story["attack"][1]
    message = step["payment"]

    d.card(20, 20, 380, 316)
    d.symbol("credit-card", 36, 32, 42, blue)
    d.text(90, 60, "A message arrives", size=20, bold=True)
    fields = {name: str(message[name]) for name in ("card_id", "event_time", "amount")}
    fields |= {name: message[name] for name in ("merchant_id", "category", "channel", "city")}
    fields["device_id"] = message["device_id"]
    for row, (name, value) in enumerate(fields.items()):
        d.text(44, 106 + row * 28, name, size=15, mono=True, soft=True)
        d.text(160, 106 + row * 28, value, size=15, mono=True)
    d.arrow((400, 178), (454, 178), color=blue)

    d.card(460, 20, 760, 316)
    d.symbol("user", 476, 32, 42, blue)
    d.text(530, 60, "The stream remembers the card", size=20, bold=True)
    before = story["profile_before"]
    if len(before["devices"]) != 1 or before["countries"] != ["ES"]:
        raise ValueError("The texts of this figure are about another card")
    facts = [
        f"{before['payments']} payments, usually €{before['usual_amount']:.0f}",
        f"{before['shops']} shops",
        "one device",
        "one country, Spain",
    ]
    d.lines(984, 112, facts, size=17, step=28)
    d.lines(
        984,
        246,
        ["The two orange payments", "come from Lisbon, from a", "device it did not know."],
        size=17,
        soft=True,
    )
    _past(d, story, (534, 92, 416, 196))
    d.arrow((840, 336), (840, 380), color=blue)

    d.card(20, 386, 890, 404)
    d.symbol("scales", 36, 398, 42, orange)
    d.text(90, 426, "Each feature raises or lowers the probability", size=20, bold=True)
    _shares(d, step, (600, 462, 232, 290))
    d.arrow((910, 588), (954, 588), color=orange)

    d.card(960, 386, 260, 404)
    d.symbol("bell-ringing", 976, 398, 42, orange)
    d.text(1030, 426, "The alert", size=20, bold=True)
    _light(d, 984, 458, step["probability"])
    d.text(1024, 492, f"{step['probability']:.1%}", size=38, bold=True)
    d.text(1024, 518, "probability of fraud", size=16, soft=True)
    d.text(984, 578, f"€{step['expected_loss']:,.2f}", size=30, bold=True)
    d.text(984, 604, "expected loss", size=16, soft=True)
    d.rule((984, 628), (1196, 628))
    rest = [
        f"A review costs €{story['review_cost']:.0f}, so",
        "an analyst gets this case,",
        "with all features and the",
        "three strongest reasons.",
    ]
    d.lines(984, 658, rest, size=17)
    return d


def _past(d: Drawing, story: dict, box: tuple[float, float, float, float]) -> None:
    """The payments of a card: time to the right, amount upwards on a log scale."""
    left, top, width, height = box
    theme, attack = d.theme, [step["payment"] for step in story["attack"][:2]]
    first = datetime.fromisoformat(story["history"][0]["event_time"])
    length = datetime.fromisoformat(attack[-1]["event_time"]) - first

    def place(payment: dict) -> Point:
        since = datetime.fromisoformat(payment["event_time"]) - first
        up = (log10(max(payment["amount"], 0.5)) + 0.31) / 3.4
        return left + width * (since / length), top + height * (1 - up)

    for amount in (1, 10, 100, 1000):
        _, y = place(attack[0] | {"amount": amount})
        d.rule((left - 8, y), (left + width + 8, y))
        d.text(left - 14, y + 5, f"€{amount:,}", size=14, soft=True, anchor="end")
    monday = first + timedelta(days=(7 - first.weekday()) % 7)
    for week in range(0, length.days // 7 + 1, 2):
        day = monday + timedelta(weeks=week)
        x, _ = place(attack[0] | {"event_time": day.isoformat()})
        d.text(x, top + height + 30, f"{day.day} {day:%b}", size=14, soft=True, anchor="middle")
    for payment in story["history"]:
        d.dot(*place(payment), 5, theme.blue)
    for payment in attack:
        d.dot(*place(payment), 7, theme.orange)
    x, y = place(attack[-1])
    d.text(x - 14, y + 6, "this payment", size=15, anchor="end", halo=True)


def _shares(d: Drawing, step: dict, box: tuple[float, float, float, float]) -> None:
    """The percentage points of the strongest features, to both sides of zero."""
    left, top, width, height = box
    theme, points = d.theme, step["percentage_points"]
    strongest = sorted(points, key=lambda name: -abs(points[name]))[:9]
    rows = [(name, step["sentences"][name], points[name]) for name in strongest]
    rows.sort(key=lambda row: -row[2])
    rest = sum(value for name, value in points.items() if name not in strongest)
    rows.append((f"{len(points) - len(strongest)} others", "", rest))

    low, high = min(value for *_, value in rows), max(value for *_, value in rows)
    zero, line = left - width * min(low, 0) / (high - low), height / len(rows)
    d.rule((zero, top), (zero, top + height))
    d.text(zero - 10, top - 10, "lowers", size=14, soft=True, anchor="end")
    d.text(zero + 10, top - 10, "raises", size=14, soft=True)
    for row, (name, sentence, value) in enumerate(rows):
        middle = top + (row + 0.5) * line
        length = width * abs(value) / (high - low)
        d.text(44, middle + 5, name, size=15, mono=True)
        d.text(226, middle + 5, sentence, size=15, soft=True)
        color = theme.red if value > 0 else theme.green
        d.bar(zero if value > 0 else zero - length, middle - 8, max(length, 2), 16, color)
        shown = f"{value:+.1f}".replace("-", "\N{MINUS SIGN}")
        d.text(884, middle + 5, shown, size=15, anchor="end")
    total = f"The percentage points of all {len(points)} features add up to the probability."
    d.text(226, top + height + 22, total, size=14, soft=True)


def _light(d: Drawing, x: float, y: float, probability: float) -> None:
    """A traffic light with the lamp of the level that the dashboard shows."""
    d.bar(x, y, 26, 66, "#2b313b", radius=13)
    lit = 0 if probability >= 0.5 else 1 if probability >= 0.05 else 2
    for place, color in enumerate((d.theme.red, d.theme.amber, d.theme.green)):
        d.dot(x + 13, y + 14 + 19 * place, 7.5, color if place == lit else "#565e6a")


def _fit(points: Sequence[Point], box: tuple[float, float, float, float]) -> list[Point]:
    """Moves and stretches a line into a box: left, top, width, height."""
    left, top, width, height = box
    across, up = zip(*points, strict=True)
    low, high = min(up), max(up)
    return [
        (left + width * a / max(across), top + height * (1 - (b - low) / (high - low)))
        for a, b in points
    ]


DIAGRAMS: tuple[Callable[[Theme], Drawing], ...] = (
    system,
    streams,
    simulator,
    timeline,
    payment,
    *architecture_diagrams.DIAGRAMS,
    *monitoring_diagrams.DIAGRAMS,
    *case_diagrams.DIAGRAMS,
    *component_diagrams.DIAGRAMS,
)


def banner(theme: Theme) -> Drawing:
    """The picture at the top of the README."""
    d = Drawing(
        1240, 320, theme, "Payments pass a scorecard. Fraud turns orange and leaves the flow"
    )
    d.lines(24, 108, ["Fraud prevention", "in real time"], step=56, size=50, bold=True)
    text = [
        "A simulated bank sends payments. MageML",
        "streams score each one and explain the",
        "alerts. Analysts decide.",
    ]
    d.lines(26, 212, text, step=27, size=19, soft=True)

    random, gate, lanes = Random(5), 860, range(52, 284, 29)
    for lane, y in enumerate(lanes):
        for place in range(7):
            fraud = (lane, place) in {(1, 2), (3, 5), (5, 0), (6, 4)}
            goal = (1140, 84) if fraud else (1140, 236)
            way = [(560, y), (gate + 60, y), (1050, goal[1]), goal]
            d.traveller(
                way,
                seconds=9 + lane % 3,
                start=(place + random.random() * 0.8) / 7,
                radius=5.5,
                colors=(theme.blue, theme.orange if fraud else theme.blue),
                turn=0.5,
            )
    d.card(gate - 38, 30, 76, 260, fill=theme.surface)
    d.symbol("scales", gate - 28, 132, 56, theme.gray)
    for y, symbol, color in ((84, "bell-ringing", theme.orange), (236, "stack", theme.blue)):
        d.card(1132, y - 42, 84, 84, fill=theme.surface)
        d.symbol(symbol, 1148, y - 26, 52, color)
    return d


def main() -> None:
    for theme in THEMES:
        banner(theme).save(IMAGES / f"banner-{theme.name}.svg")
        for diagram in DIAGRAMS:
            name = diagram.__name__.replace("_", "-")
            diagram(theme).save(IMAGES / "diagrams" / f"{name}-{theme.name}.svg")


if __name__ == "__main__":
    main()
