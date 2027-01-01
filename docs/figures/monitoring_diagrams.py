"""Diagrams of the monitoring and of the lab."""

from __future__ import annotations

import json
from math import log
from pathlib import Path

from drawing import Drawing
from theme import Theme

ROOT = Path(__file__).resolve().parents[2]
MODEL = ROOT / "ml_and_experimentation/reports/model.json"


def monitoring(theme: Theme) -> Drawing:
    d = Drawing(1240, 780, theme, "The four pipelines of the monitoring service, block by block")
    blue, orange, gray = theme.blue, theme.orange, theme.gray

    d.card(20, 20, 1200, 410)
    d.text(44, 54, "judge_days", size=19, bold=True)
    d.text(1196, 54, "every minute, if a day is over", size=16, soft=True, anchor="end")

    d.symbol("stack", 70, 76, 50, blue)
    d.text(128, 108, "Delta Lake", size=16)
    d.arrow((95, 130), (95, 160), color=blue)
    d.block(44, 166, 220, "credit-card", blue, "payments_to_judge", "a day from 4 to 4")
    d.logo("postgresql", 70, 274, 46)
    d.text(128, 304, "reports of fraud", size=16)
    d.arrow((95, 270), (95, 238), color=gray)

    d.arrow((264, 199), (296, 199), color=blue)
    measuring = (
        (
            ("tray", blue, "check_data", "whole? Evidently"),
            ("sliders-horizontal", blue, "compare_inputs", "moved? NannyML"),
            ("scales", blue, "explain_scores", "alerts and points"),
        ),
        (
            ("gauge", blue, "estimate_performance", "recall by NannyML"),
            ("phone-call", orange, "count_reports", "against the usual number"),
            ("detective", orange, "explain_fraud", "which points are gone"),
        ),
    )
    for column, blocks in enumerate(measuring):
        for row, (symbol, color, name, text) in enumerate(blocks):
            x, width = ((302, 220), (532, 256))[column]
            d.block(x, 88 + row * 78, width, symbol, color, name, text)
    d.card(302, 346, 486, 54, dashed=True, radius=10)
    d.symbol("database", 312, 355, 36, blue)
    d.text(358, 379, "the test days of the scorecard, with fitted monitors", size=15, soft=True)
    for middle in (412, 660):
        d.rule((middle, 310), (middle, 346), dashed=True)

    d.arrow((788, 199), (820, 199), color=blue)
    d.block(826, 166, 158, "heartbeat", orange, "diagnose", "main cause")
    d.arrow((984, 199), (1000, 199), (1000, 160), (1010, 160), color=blue)
    d.arrow((984, 199), (1000, 199), (1000, 238), (1010, 238), color=orange)
    d.block(1012, 127, 186, "table", blue, "save_verdicts", "one row per day")
    d.block(1012, 205, 186, "bell-ringing", orange, "tell_people", "once per problem")
    d.logo("postgresql", 1040, 74, 44)
    d.text(1092, 102, "monitoring", size=15, mono=True)
    d.symbol("webhooks-logo", 1040, 284, 44, gray)
    d.text(1092, 312, "chat, if set", size=15, soft=True)

    lanes = (
        (
            "set_reference",
            "once per scorecard",
            (
                (232, "credit-card", blue, "reference_payments", "14 test days"),
                (180, "ruler", blue, "fit_monitors", "NannyML"),
            ),
            ("database", "volume"),
        ),
        (
            "watch_hours",
            "every minute, if an hour is over",
            (
                (172, "clock", blue, "hours_so_far", "six signals"),
                (162, "trend-up", orange, "find_shifts", "River, ruptures"),
                (168, "bell-ringing", orange, "tell_people", "once per event"),
            ),
            None,
        ),
        (
            "report_day",
            "when somebody asks",
            (
                (212, "file-text", blue, "evidently_report", "every column"),
                (170, "table", blue, "save_report", "as HTML"),
            ),
            ("browser", "page"),
        ),
    )
    for number, (title, note, blocks, goal) in enumerate(lanes):
        x, y = 20 + number % 2 * 610, 450 + number // 2 * 165
        middle = y + 92
        d.card(x, y, 590, 145)
        d.text(x + 24, y + 34, title, size=19, bold=True)
        d.text(x + 566, y + 34, note, size=16, soft=True, anchor="end")
        at, gap = x + 24, 30 if goal else 20
        for place, (width, *block) in enumerate(blocks):
            if place:
                d.arrow((at - gap, middle), (at - 6, middle), color=blue)
            symbol, color, name, text = block
            d.block(at, middle - 33, width, symbol, color, name, text)
            at += width + gap
        if goal:
            d.arrow((at - gap, middle), (at - 2, middle), color=blue)
            d.symbol(goal[0], at + 8, middle - 34, 46, gray)
            d.text(at + 31, middle + 30, goal[1], size=15, anchor="middle")
    d.card(630, 615, 590, 145, dashed=True)
    d.symbol("heartbeat", 654, 645, 60, blue)
    d.text(730, 664, "Model watch reads the tables", size=19, bold=True)
    text = [
        "It never waits for a pipeline, and the",
        "pipelines do not know that it exists.",
    ]
    d.lines(730, 692, text, size=16, soft=True)
    return d


def clocks(theme: Theme) -> Drawing:
    """The reports of `model.json` say how fast a bank hears of fraud."""
    d = Drawing(1240, 430, theme, "What is known how long after a payment, and who uses it")
    blue, orange = theme.blue, theme.orange
    left, right = 330, 1190

    def x(hours: float) -> float:
        """A logarithmic axis from half an hour to four weeks."""
        return left + (right - left) * log(hours / 0.5) / log(24 * 28 / 0.5)

    ticks = ((1, "1 hour"), (6, "6 hours"), (25, "1 day"), (24 * 7, "1 week"), (24 * 28, "4 weeks"))
    for hours, name in ticks:
        d.rule((x(hours), 16), (x(hours), 384))
        d.text(x(hours), 408, name, size=15, soft=True, anchor="middle" if hours < 672 else "end")
    d.text(left - 6, 408, "after the payment", size=15, soft=True, anchor="end")

    rows = (
        (32, "credit-card", blue, "Payment and score", "known at once"),
        (120, "clock", blue, "From hour to hour", "watch_hours"),
        (208, "calendar-dots", blue, "The verdict on the day", "judge_days"),
        (300, "phone-call", orange, "Reports of fraud", "share that is known"),
    )
    for y, symbol, color, title, note in rows:
        d.symbol(symbol, 24, y - 8, 50, color)
        d.text(86, y + 14, title, size=18, bold=True)
        d.text(86, y + 36, note, size=15, soft=True, mono="_" in note)
    d.band(left, 32, right - left, 42, blue, 0.22)
    d.text(left + 14, 60, "features, points and alerts", size=16)
    d.band(x(4), 120, x(7) - x(4), 42, blue, 0.3)
    d.text(x(7) + 14, 138, "A field that breaks or a flood of alerts", size=16)
    d.text(x(7) + 14, 159, "leads to a message after 4 to 7 hours", size=16)
    d.band(x(25), 208, 46, 42, blue, 0.3)
    d.text(x(25) + 60, 226, "Is the data whole? Did the inputs", size=16)
    d.text(x(25) + 60, 247, "move? Is the scorecard still good?", size=16)

    delay = json.loads(MODEL.read_text())["report_delay"]
    known = [(24 * day, share) for day, share in zip(delay["days"], delay["known"], strict=True)]
    bottom, tall = 372, 74
    d.rule((left, bottom), (right, bottom))
    d.curve([(x(hours), bottom - tall * share) for hours, share in known if hours <= 672], orange)
    for hours in (6, 24, 24 * 7, 24 * 28):
        share = dict(known)[hours]
        d.dot(x(hours), bottom - tall * share, 5, orange)
        side = "end" if hours == 672 else "middle"
        d.text(x(hours), bottom - tall * share - 12, f"{share:.0%}", size=16, anchor=side)
    return d


def lab(theme: Theme) -> Drawing:
    d = Drawing(
        1240, 640, theme, "Where twelve changes act on the simulated bank, and who sees them"
    )
    blue, orange, gray = theme.blue, theme.orange, theme.gray

    d.card(20, 20, 290, 600)
    d.symbol("sliders-horizontal", 34, 32, 42, blue)
    d.text(86, 60, "You change the bank", size=19, bold=True)
    ways = (
        ("browser", "on the page, with sliders"),
        ("file-code", "with a file in YAML"),
        ("code", "through the API"),
    )
    for row, (symbol, text) in enumerate(ways):
        d.symbol(symbol, 40, 92 + row * 42, 32, blue)
        d.text(86, 114 + row * 42, text, size=17)
    d.rule((40, 232), (290, 232))
    text = ["A change has a first day,", "a strength from 0 to 1", "and a shape:"]
    d.lines(40, 264, text, size=17, soft=True)
    shapes = (
        ("sudden", ((0, 0), (2, 0), (2, 1), (8, 1))),
        ("gradual", ((0, 0), (2, 0), (6, 1), (8, 1))),
        ("temporary", ((0, 0), (2, 0), (2, 1), (5, 1), (5, 0), (8, 0))),
        (
            "recurring",
            (
                (0, 0),
                (1, 0),
                (1, 1),
                (2.7, 1),
                (2.7, 0),
                (4.4, 0),
                (4.4, 1),
                (6.1, 1),
                (6.1, 0),
                (8, 0),
            ),
        ),
    )
    for number, (name, points) in enumerate(shapes):
        x, y = 40 + number % 2 * 130, 338 + number // 2 * 134
        d.card(x, y, 120, 92, fill=theme.surface, radius=10)
        d.curve([(x + 12 + a * 12, y + 72 - b * 48) for a, b in points], blue)
        d.text(x + 60, y + 114, name, size=16, anchor="middle")
    d.arrow((310, 320), (364, 320), color=blue)

    d.card(370, 20, 520, 600)
    d.symbol("calendar-dots", 384, 32, 42, blue)
    d.text(436, 60, "One simulated day", size=19, bold=True)
    parts = (
        (
            ("credit-card", blue, "Purchases", "data drift, and a new habit"),
            (
                ("shopping-cart-simple", "Shopping moves online"),
                ("coins", "Prices rise"),
                ("airplane-tilt", "The holidays begin"),
                ("user-plus", "New customers arrive"),
                ("game-controller", "A new habit"),
            ),
        ),
        (
            ("detective", orange, "Attacks", "concept drift and label shift"),
            (
                ("mask-happy", "Fraudsters learn"),
                ("device-mobile", "A new kind of fraud"),
                ("waves", "A wave of fraud"),
            ),
        ),
        (
            ("broadcast", blue, "Messages", "broken data"),
            (("link-break", "Devices go missing"), ("tag", "Cents for euros")),
        ),
        (
            ("phone-call", gray, "Reports", "trouble with the labels"),
            (("hourglass", "Reports pile up"), ("tray", "Reports get lost")),
        ),
    )
    y = 88
    for (symbol, color, title, family), changes in parts:
        height = 54 + (len(changes) + 1) // 2 * 34
        d.card(386, y, 488, height, fill=theme.surface, radius=10)
        d.symbol(symbol, 396, y + 6, 36, color)
        d.text(442, y + 30, title, size=17, bold=True)
        d.text(860, y + 30, family, size=16, soft=True, anchor="end")
        for number, (icon, name) in enumerate(changes):
            across, down = 402 + number % 2 * 234, y + 46 + number // 2 * 34
            d.symbol(icon, across, down, 26, color)
            d.text(across + 36, down + 19, name, size=16)
        y += height + 21
    d.arrow((890, 200), (944, 200), color=blue)

    d.card(950, 20, 270, 360)
    d.symbol("heartbeat", 964, 32, 42, blue)
    d.text(1016, 60, "The monitoring", size=19, bold=True)
    d.text(970, 106, "sees what a bank sees:", size=17, soft=True)
    for row, (symbol, color, text) in enumerate(
        (
            ("credit-card", blue, "payments"),
            ("scales", blue, "scores and alerts"),
            ("phone-call", gray, "reports, if they come"),
        )
    ):
        d.symbol(symbol, 970, 122 + row * 42, 32, color)
        d.text(1014, 144 + row * 42, text, size=17)
    d.rule((970, 262), (1200, 262))
    d.symbol("eye-slash", 970, 276, 34, gray)
    text = ["It never learns who the", "thieves are or what you", "have changed."]
    d.lines(1014, 294, text, size=17, soft=True)
    d.arrow((1085, 380), (1085, 434), color=blue)

    d.card(950, 440, 270, 180)
    d.symbol("graduation-cap", 964, 450, 42, blue)
    d.text(1016, 478, "You compare", size=19, bold=True)
    text = ["what you did with what", "the monitoring found,", "and how long it took."]
    d.lines(970, 520, text, size=17, soft=True)
    d.arrow(
        (310, 560),
        (340, 560),
        (340, 630),
        (920, 630),
        (920, 560),
        (944, 560),
        color=gray,
        flow=False,
        dashed=True,
    )
    return d


def causes(theme: Theme) -> Drawing:
    """The order is that of `diagnose.py`."""
    d = Drawing(1240, 744, theme, "Six questions that lead from a symptom to its cause")
    act, watch, calm = theme.orange, theme.amber, theme.gray
    rows = (
        (
            ("tray", "Did a check of the data fail?", "page Data"),
            ("link-break", act, "Broken data", "Repair the source first, whatever else moved"),
            "broken data",
        ),
        (
            (
                "phone-call",
                "Fewer reports, and as many alerts as before?",
                "pages Fraud found, Score",
            ),
            (
                "hourglass",
                act,
                "The reports are late or lost",
                "Repair their way, and train on none of these days",
            ),
            "trouble with labels",
        ),
        (
            ("detective", "Did fewer of the reported cards have an alert?", "page Fraud found"),
            ("mask-happy", act, "The fraud has changed", "A rule today, a new training soon"),
            "concept drift",
        ),
        (
            ("chart-bar", "More reports, with the usual share of alerts?", "page Fraud found"),
            ("waves", act, "A wave of fraud", "More analysts. The scorecard is as good as before"),
            "label shift",
        ),
        (
            ("bell-ringing", "Many more alerts, and no more fraud?", "page Score"),
            (
                "game-controller",
                act,
                "Honest people do something new",
                "A higher cost of a review until the next training",
            ),
            "concept drift",
        ),
        (
            ("sliders-horizontal", "Did only the inputs move?", "page Inputs"),
            (
                "shopping-cart-simple",
                watch,
                "Payments look different",
                "Nothing to do, as long as the scorecard finds its share",
            ),
            "data drift",
        ),
    )
    for number, (question, answer, family) in enumerate(rows):
        y = 20 + number * 104
        symbol, asked, place = question
        d.card(20, y, 500, 78)
        d.symbol(symbol, 34, y + 15, 48, theme.blue)
        d.text(96, y + 34, asked, size=17, bold=True)
        d.text(96, y + 59, place, size=16, soft=True)
        d.arrow((520, y + 39), (600, y + 39), color=calm, flow=False)
        d.text(560, y + 28, "yes", size=16, soft=True, anchor="middle")
        d.arrow((58, y + 78), (58, y + 98), color=calm, flow=False)
        d.text(78, y + 97, "no", size=16, soft=True)
        symbol, color, cause, advice = answer
        d.card(612, y, 608, 78)
        d.bar(612, y + 12, 5, 54, color)
        d.symbol(symbol, 630, y + 15, 48, color)
        d.text(692, y + 34, cause, size=17, bold=True)
        d.text(1202, y + 34, family, size=16, soft=True, anchor="end")
        d.text(692, y + 59, advice, size=16, soft=True)
    d.card(20, 644, 500, 78, dashed=True)
    d.symbol("heartbeat", 34, 659, 48, calm)
    d.text(96, 689, "Everything is as usual", size=17, bold=True)
    for y, color, text in (
        (672, act, "somebody has to act"),
        (702, watch, "something changed, without harm so far"),
    ):
        d.bar(612, y - 14, 5, 20, color)
        d.text(630, y + 2, text, size=16, soft=True)
    return d


DIAGRAMS = (monitoring, clocks, lab, causes)
