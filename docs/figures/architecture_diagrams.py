"""Diagrams of what holds the system together: transactions, tables and the first start."""

from __future__ import annotations

from collections.abc import Sequence

from drawing import Drawing
from theme import Theme


def commits(theme: Theme) -> Drawing:
    d = Drawing(1240, 662, theme, "What commits together, and what three crashes leave behind")
    blue, orange, green, gray = theme.blue, theme.orange, theme.green, theme.gray

    d.card(20, 20, 1200, 196)
    d.text(44, 54, "A transaction of score_payments", size=19, bold=True)
    d.text(1196, 54, "up to 2,000 payments at a time", size=16, soft=True, anchor="end")
    d.topic(44, 109, 106, "payments", blue)
    d.arrow((159, 128), (188, 128), color=blue)
    d.block(194, 95, 226, "code", blue, "five blocks", "features, score, reasons")
    d.arrow((420, 128), (450, 128), color=blue)
    d.card(456, 82, 560, 92, dashed=True, fill="none")
    parts = (
        ("scales", blue, "scores"),
        ("bell-ringing", orange, "alerts"),
        ("x-circle", gray, "refusals"),
        ("database", blue, "new profiles"),
        ("push-pin", gray, "the position"),
    )
    for number, (symbol, color, name) in enumerate(parts):
        middle = 512 + number * 112
        d.symbol(symbol, middle - 21, 92, 42, color)
        d.text(middle, 158, name, size=16, anchor="middle")
    d.text(
        736,
        200,
        "No other stream sees any of it before the commit",
        size=16,
        soft=True,
        anchor="middle",
    )
    d.arrow((1016, 128), (1052, 128), color=green)
    d.symbol("check-circle", 1060, 102, 52, green)
    d.lines(1120, 122, ["all of it", "at once"], size=16, step=22)

    lanes = (
        (
            "A crash before the commit",
            ("score_payments", "detect_card_testing", "archive_scores"),
            (("batch 1", True), ("batch 2", False)),
            (("batch 2", True), ("batch 3", True)),
            ("Nothing of batch 2 is visible", "It is read again, with the profiles of batch 1"),
        ),
        (
            "A crash after the commit",
            ("score_payments", "detect_card_testing", "archive_scores"),
            (("batch 1", True), ("batch 2", True)),
            (("batch 3", True), ("batch 4", True)),
            ("The results and the position are there", "So the stream goes on with batch 3"),
        ),
    )
    for number, (title, streams, before, after, notes) in enumerate(lanes):
        y = 236 + number * 140
        _lane(d, y, title, streams)
        for place, (name, done) in enumerate((*before, *after)):
            x = (330, 474, 754, 898)[place]
            d.card(
                x,
                y + 28,
                134,
                44,
                fill=theme.surface if done else "none",
                line=blue if done else gray,
                dashed=not done,
                radius=10,
            )
            d.text(x + 67, y + 56, name, anchor="middle", soft=not done)
        for x, note in zip((330, 754), notes, strict=True):
            d.text(x, y + 102, note, size=16, soft=True)

    y = 516
    _lane(d, y, "A crash between two stores", ("store_alerts", "store_reports"))
    batches = (
        (330, "batch 1", "rows", "position"),
        (474, "batch 2", "rows", None),
        (754, "batch 2", None, "position"),
        (898, "batch 3", "rows", "position"),
    )
    for x, _, rows, position in batches:
        for left, width, name, done in (
            (x, 58, "rows", rows),
            (x + 60, 74, "position", position),
        ):
            d.card(
                left,
                y + 28,
                width,
                44,
                fill=theme.surface if done else "none",
                line=(orange if name == "rows" else gray) if done else gray,
                dashed=not done,
                radius=10,
            )
            d.text(left + width / 2, y + 55, name, size=15, soft=not done, anchor="middle")
    d.text(330, y + 102, "The rows of batch 2 are stored, its position is not", size=16, soft=True)
    d.text(754, y + 102, "It comes again. The table skips each known key", size=16, soft=True)
    return d


def _lane(d: Drawing, y: float, title: str, streams: Sequence[str]) -> None:
    """A row in which time goes to the right, with a crash in the middle."""
    theme = d.theme
    d.card(20, y, 1200, 126)
    d.text(44, y + 40, title, size=17, bold=True)
    for row, name in enumerate(streams):
        d.text(44, y + 65 + row * 22, name, size=15, mono=True, soft=True)
    d.symbol("x-circle", 616, y + 26, 48, theme.orange)
    d.arrow((672, y + 50), (746, y + 50), color=theme.gray, flow=False, dashed=True, width=2)
    d.symbol("check-circle", 1060, y + 26, 48, theme.green)
    d.lines(1116, y + 46, ["each row", "once"], size=16, step=21)


def tables(theme: Theme) -> Drawing:
    d = Drawing(1240, 1010, theme, "The tables of PostgreSQL, and the two keys that join them")
    blue, orange, gray = theme.blue, theme.orange, theme.gray

    groups = (
        (20, 20, 740, 338, "public", "written by two streams and the analysts"),
        (20, 378, 740, 242, "analysis", "written by the case analysis"),
        (20, 640, 740, 242, "desk", "written by the Case desk"),
        (780, 20, 440, 722, "monitoring", "written by the service"),
    )
    for x, y, width, height, name, note in groups:
        d.card(x, y, width, height)
        d.text(x + (44 if x == 20 else 24), y + 34, name, size=17, mono=True, bold=True)
        d.text(x + width - 24 - 20 * (x > 20), y + 34, note, size=16, soft=True, anchor="end")

    first = 64, 336  # left edge and width of the tables with a payment
    second = 420, 316
    for y in (112, 304):
        d.arrow((400, y), (578, y), (578, 160 if y < 200 else 256), color=gray, flow=False, width=2)
    d.arrow((400, 208), (414, 208), color=gray, flow=False, width=2)
    _table(
        d,
        *first,
        70,
        "alerts",
        "a flagged payment",
        "alert_id payment_id",
        "score, loss, reasons, evidence",
    )
    _table(
        d, *first, 166, "fraud_reports", "a report", "payment_id", "card, amount, time of the call"
    )
    _table(
        d, *first, 262, "reviews", "a decision", "review_id payment_id", "decision, analyst, note"
    )
    _table(
        d, *second, 166, "review_queue", "a case", "payment_id", "a view: open, decided or closed"
    )

    _table(d, *first, 428, "cases", "an alert", "payment_id", "five answers about it:", height=180)
    answers = (
        ("unusual", "how rare it is"),
        ("second_opinion", "boosted trees"),
        ("versions", "eight trainings"),
        ("similar_cases", "how others ended"),
        ("pattern", "the kind of fraud"),
    )
    for row, (name, what) in enumerate(answers):
        d.text(78, 522 + row * 19.5, name, size=14, mono=True)
        d.text(386, 522 + row * 19.5, what, size=15, soft=True, anchor="end")
    _table(d, *second, 428, "forests", "14 days", "last_day", "an isolation forest as a file")
    _table(d, *second, 524, "facts", "a topic", "name", "patterns, rules, track record …")

    _table(
        d, *first, 690, "steps", "an action", "step_id payment_id", "checks, scenarios, decisions"
    )
    _table(
        d,
        *first,
        786,
        "practice",
        "an answer",
        "answer_id payment_id",
        "form, decision, truth, time",
    )
    _table(d, *second, 690, "rules", "a proposal", "rule_id", "conditions, test, analyst")
    text = ["Decisions and steps are only added, so a", "changed mind stays on record."]
    d.lines(434, 822, text, size=15, soft=True)

    d.card(20, 902, 740, 88, dashed=True)
    d.symbol("stack", 682, 920, 52, blue)
    d.text(78, 939, "scored_payments", size=16, mono=True, bold=True)
    d.text(664, 939, "the Delta table, outside of PostgreSQL", size=15, soft=True, anchor="end")
    d.text(78, 968, "payment_id", size=14, mono=True, color=orange)
    what = "every payment with its 17 features and its score"
    d.text(664, 968, what, size=15, soft=True, anchor="end")
    with_payment = (120, 216, 312, 478, 740, 836, 963)
    d.curve([(42, y) for y in (with_payment[0], with_payment[-1])], orange, 2)
    for y in with_payment:
        d.curve([(42, y), (62 if y < 900 else 72, y)], orange, 2)
        d.dot(42, y, 5.5, orange)

    verdicts = (
        ("reference", "a scorecard", "model_version", "its test days and usual values"),
        ("days", "a verdict", "model_version day", "findings, state of each question"),
        ("measures", "a number", "model_version day monitor subject", "value, usual value, limits"),
        ("hours", "a signal in an hour", "model_version hour signal", "value"),
        (
            "shifts",
            "a change",
            "model_version signal found_at",
            "since when, how large, is it back",
        ),
        ("notices", "a message", "cause since", "title, text, when it was sent"),
        ("reports", "a page", "day", "a report of Evidently as HTML"),
    )
    d.curve([(1198, 120), (1198, 504)], blue, 2)
    for number, (name, row, keys, content) in enumerate(verdicts):
        y = 70 + number * 96
        _table(d, 804, 372, y, name, row, keys, content)
        if "model_version" in keys:
            d.curve([(1178, y + 50), (1198, y + 50)], blue, 2)
            d.dot(1198, y + 50, 5.5, blue)

    d.card(780, 762, 440, 228, fill="none", dashed=True)
    d.symbol("key", 796, 772, 36, gray)
    d.text(842, 797, "Two keys", size=19, bold=True)
    notes = (
        (
            828,
            orange,
            "payment_id",
            (
                "leads from an alert to its report, its decisions,",
                "its answers and the payment itself",
            ),
        ),
        (
            898,
            blue,
            "model_version",
            ("ties a verdict to its scorecard. A new one", "starts with a reference of its own"),
        ),
    )
    for y, color, name, text in notes:
        d.dot(811, y - 5, 5.5, color)
        d.text(828, y, name, size=15, mono=True, color=color)
        d.lines(828, y + 22, text, size=16, soft=True, step=21)
    d.text(828, 972, "In gray beside a name: what one row is", size=16, soft=True)
    return d


def _table(
    d: Drawing,
    x: float,
    width: float,
    y: float,
    name: str,
    row: str,
    keys: str,
    content: str,
    height: float = 84,
) -> None:
    """A table with its key, the name of what one row holds, and its main columns."""
    colors = {"payment_id": d.theme.orange, "model_version": d.theme.blue}
    d.card(x, y, width, height, fill=d.theme.surface, radius=10)
    d.text(x + 14, y + 25, name, size=16, mono=True, bold=True)
    d.text(x + width - 14, y + 25, row, size=15, soft=True, anchor="end")
    at = x + 14
    for key in keys.split():
        d.text(at, y + 50, key, size=14, mono=True, color=colors.get(key))
        at += len(key) * 8.43 + 13
    d.text(x + 14, y + 72, content, size=15, soft=True)


def first_start(theme: Theme) -> Drawing:
    """The times are those in docs/operations.md, measured with six processors."""
    d = Drawing(1240, 504, theme, "The first seven minutes after `make up`, service by service")
    blue, orange, green = theme.blue, theme.orange, theme.green
    left, minute = 318, 126

    def x(minutes: float) -> float:
        return left + minutes * minute

    def period(y: float, begin: float, end: float, color: str, tint: float, text: str = "") -> None:
        d.bar(x(begin), y, x(end) - x(begin), 56, theme.surface, radius=0)
        d.band(x(begin), y, x(end) - x(begin), 56, color, tint)
        d.text(x(begin) + 14, y + 35, text, size=16, soft=tint < 0.2)

    for number in range(8):
        d.rule((x(number), 20), (x(number), 456))
        name = "start" if number == 0 else f"{number} min"
        d.text(x(number), 482, name, size=15, soft=True, anchor="middle" if number < 7 else "end")
    lanes = (
        (
            ("bank", blue, "The simulated bank", "simulator"),
            "six weeks at once",
            "live: a day of the bank takes 24 minutes",
        ),
        (
            ("scales", blue, "The scores", "scoring"),
            "two million scores",
            "live: a score follows 44 ms after its payment",
        ),
        (
            ("heartbeat", blue, "The monitoring", "monitoring"),
            "learns what is usual, judges two weeks",
            "each hour and each day",
        ),
        (
            ("folders", orange, "The case analysis", "analysis"),
            "first the open alerts, then all others",
            "each new alert",
        ),
    )
    for number, ((symbol, color, title, name), work, after) in enumerate(lanes):
        y = 26 + number * 88
        d.symbol(symbol, 24, y, 50, color)
        d.text(86, y + 22, title, size=18, bold=True)
        d.text(86, y + 45, name, size=15, mono=True, soft=True)
        if number < 2:
            period(y, 0, 1.5, color, 0.3, work)
            period(y, 1.5, 7, color, 0.1, after)
        else:  # It is done after four to five minutes.
            period(y, 1.5, 4, color, 0.3, work)
            period(y, 4, 5, color, 0.2)
            period(y, 5, 7, color, 0.1, after)
    y = 26 + 4 * 88
    d.symbol("browser", 24, y, 50, green)
    d.text(86, y + 22, "What you can look at", size=18, bold=True)
    d.text(86, y + 45, "127.0.0.1", size=15, mono=True, soft=True)
    period(y, 0, 4, green, 0.1, "the dashboard at 8501, cases at 8503")
    period(y, 4, 5, green, 0.2)
    period(y, 5, 7, green, 0.3, "all verdicts, all answers")
    return d


def one_writer(theme: Theme) -> Drawing:
    """The modes of DuckDB are those of https://duckdb.org/docs/2.0/connect/concurrency.html."""
    d = Drawing(
        1240, 452, theme, "One program writes and four read: a file of DuckDB, a Delta table"
    )
    blue, orange, green, gray = theme.blue, theme.orange, theme.green, theme.gray
    readers = ("monitoring", "analysis", "Case desk", "dashboard")

    for x, title in ((20, "A database file of DuckDB"), (630, "A Delta table that DuckDB reads")):
        d.card(x, 20, 590, 412)
        d.text(x + 24, 54, title, size=19, bold=True)
        d.block(x + 170, 74, 250, "table", blue, "archive_scores", "writes every five seconds")
        d.arrow((x + 295, 140), (x + 295, 172), color=blue)

    d.card(44, 178, 542, 76, fill=theme.surface, line=blue)
    d.symbol("database", 166, 192, 48, blue)
    d.text(228, 210, "one file", size=17, bold=True)
    d.text(228, 235, "open for writing in one process", size=16, soft=True)
    d.card(654, 178, 542, 76, fill="none", dashed=True)
    for number, day in enumerate(("1 March", "2 March", "now")):
        x = 666 + number * 116
        d.card(x, 190, 108, 52, fill=theme.surface, line=blue if number == 2 else None, radius=8)
        d.symbol("file-text", x + 6, 200, 32, blue)
        d.text(x + 42, 222, day, size=15)
    d.card(1014, 190, 170, 52, fill=theme.surface, radius=8)
    d.symbol("list-checks", 1020, 200, 32, green)
    d.lines(1058, 212, ["a log says", "which files count"], size=14, soft=True, step=18)

    for number, name in enumerate(readers):
        for start, works in ((20, False), (630, True)):
            x = start + 24 + number * 137
            middle = x + 65
            d.card(x, 338, 131, 44, fill=theme.surface, radius=10)
            d.logo("duckdb", x + 9, 350, 20)
            d.text(x + 36, 365, name, size=15, soft=not works)
            if works:
                d.arrow((middle, 254), (middle, 332), color=blue)
            else:
                d.arrow((middle, 332), (middle, 262), color=gray, flow=False, dashed=True, width=2)
                d.dot(middle, 296, 15, theme.card)
                d.symbol("x-circle", middle - 17, 279, 34, orange)
    d.text(44, 414, "Nobody else can open the file in the meantime", size=16, soft=True)
    d.text(654, 414, "Each reader sees the last complete version", size=16, soft=True)
    return d


DIAGRAMS = (commits, tables, first_start, one_writer)
