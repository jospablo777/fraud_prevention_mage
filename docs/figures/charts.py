# /// script
# requires-python = ">=3.12"
# dependencies = ["matplotlib>=3.11", "numpy>=2.4", "pyyaml>=6.0.3"]
# ///
"""Draws the charts of the documentation from the reports: `uv run docs/figures/charts.py`.

`fraud-ml` writes the reports to `ml_and_experimentation/reports` and the scorecard to the
MageML project, and the scripts in `benchmarks` write their results. Names of charts as arguments
draw only those.
"""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import matplotlib as mpl
import numpy as np
import yaml
from matplotlib.axes import Axes
from matplotlib.figure import Figure
from matplotlib.patches import PathPatch
from matplotlib.path import Path as Outline
from matplotlib.ticker import FuncFormatter, NullLocator
from theme import FONTS, IMAGES, THEMES, Theme

ROOT = Path(__file__).resolve().parents[2]
REPORTS = ROOT / "ml_and_experimentation/reports"
SCORECARD = ROOT / "fraud_prevention_pipeline/models/scorecard.json"
RESULTS = ROOT / "benchmarks/results"

WIDTH = 9.6  # inches, for every figure
THIN, THICK = 2.0, 7.0  # lines in points

CHARTS: dict[str, Callable[[Theme], Figure]] = {}


def chart(draw: Callable[[Theme], Figure]) -> Callable[[Theme], Figure]:
    CHARTS[draw.__name__] = draw
    return draw


def report(name: str) -> dict[str, Any]:
    return json.loads((REPORTS / f"{name}.json").read_text())


@chart
def realism(theme: Theme) -> Figure:
    """Simulated days against the two days they are calibrated on."""
    data = report("realism")
    figure, (first, second) = panels(2, 2, height=5.6)
    hours = np.arange(24)
    for axes, name, title in (
        (first[0], "hours", "When people pay"),
        (first[1], "fraud_hours", "When fraudsters pay"),
    ):
        both(theme, axes, *(((hours, data[source][name]),) for source in ("real", "simulated")))
        axes.set(title=title, ylim=(0, None), xlim=(0, 23), xticks=range(0, 24, 4))
        axes.set_xticks(range(0, 24, 4), [f"{hour}:00" for hour in range(0, 24, 4)])
        axes.set_ylabel("times the mean")
    share = np.arange(1, 100) / 100
    axes = second[0]
    for name in ("amounts", "fraud_amounts"):
        real, simulated = (np.maximum(data[source][name], 0.5) for source in ("real", "simulated"))
        axes.plot(real, share, color=theme.gray, lw=THICK, alpha=0.45, solid_capstyle="round")
        axes.plot(simulated, share, color=theme.blue, lw=THIN)
    axes.set_xscale("log")
    axes.set(title="How much they pay", xlim=(0.5, 2500), ylim=(0, 1))
    axes.set_xticks([1, 10, 100, 1000], ["€1", "€10", "€100", "€1,000"])
    axes.xaxis.set_minor_locator(NullLocator())
    axes.yaxis.set_major_formatter(percent)
    axes.set_ylabel("payments up to this amount")
    note(theme, axes, 1.3, 0.49, "fraud", ha="left")
    note(theme, axes, 14, 0.22, "genuine", ha="left")
    sizes = list(data["real"]["attack_sizes"])
    axes = second[1]
    axes.set(title="Payments per attack", xlim=(-0.6, len(sizes) - 0.4), ylim=(0, 1))
    for offset, source, color in ((-0.17, "real", theme.gray), (0.17, "simulated", theme.blue)):
        for place, size in enumerate(sizes):
            bar(axes, place + offset, data[source]["attack_sizes"][size], 13, color)
    for place, size in enumerate(sizes):
        value = data["simulated"]["attack_sizes"][size]
        note(theme, axes, place, value + 0.05, f"{value:.0%}" if value > 0.01 else f"{value:.1%}")
    axes.set_xticks(range(len(sizes)), sizes)
    axes.yaxis.set_major_formatter(percent)
    axes.grid(visible=False, axis="x")
    legend(theme, figure, (("Real payments", theme.gray), ("Simulated payments", theme.blue)))
    return figure


@chart
def difficulty(theme: Theme) -> Figure:
    """How hard fraud is to find, by how much the fraudsters imitate their victims."""
    study, real = report("study"), report("real_payments")
    goal = real["candidates"]["boosted_trees"]["expected_loss"]
    figure, axes = panels(1, 1, height=3.4, head=0.12)
    levels = sorted({row["imitation"] for row in study["difficulty"]})

    def banks(name: str) -> np.ndarray:
        return np.array(
            [[row[name] for row in study["difficulty"] if row["imitation"] == x] for x in levels]
        )

    axes.axhspan(*goal["average_precision_95"], color=theme.gray, alpha=0.16, lw=0)
    axes.axhline(goal["average_precision"], color=theme.gray, lw=1.4)
    for name, color in (("retrained", theme.blue), ("scorecard", theme.green)):
        values = banks(name)
        axes.fill_between(levels, values.min(1), values.max(1), color=color, alpha=0.18, lw=0)
        axes.plot(levels, values.mean(1), color=color, lw=THIN, marker="o", ms=6, mec=theme.surface)
    chosen = study["usual_imitation"]
    axes.axvline(chosen, color=theme.ink, lw=1.2, ls=(0, (3, 3)))
    note(theme, axes, chosen + 0.012, 0.345, f"used here: {chosen}", ha="left", soft=False)
    note(
        theme,
        axes,
        1.0,
        goal["average_precision"] + 0.012,
        "real payments",
        ha="right",
        va="bottom",
    )
    note(
        theme, axes, 1.012, banks("retrained")[-1].mean(), "model trained on\neach level", ha="left"
    )
    note(theme, axes, 1.012, banks("scorecard")[-1].mean(), "scorecard of\nthis project", ha="left")
    axes.set(xlim=(0, 1), ylim=(0.32, 1))
    axes.set_xlabel("Imitation: chance that a fraudster copies a habit of the cardholder")
    axes.set_ylabel("Average precision")
    figure.subplots_adjust(right=0.85)
    return figure


@chart
def candidates(theme: Theme) -> Figure:
    """Ranking and probabilities on the test days."""
    model = report("model")["candidates"]
    figure, (left, right) = panels(1, 2, height=4.1)
    names = (
        ("logistic_regression", "Logistic regression", theme.gray),
        ("boosted_trees", "Boosted trees", theme.green),
        ("scorecard", "Scorecard", theme.blue),
    )
    for name, _, color in names:
        curve = model[name]["precision_recall"]
        left.plot(curve["recall"], curve["precision"], color=color, lw=THIN)
    test = model["scorecard"]["test"]
    left.plot(
        test["recall"], test["precision"], "o", ms=9, color=theme.blue, mec=theme.surface, mew=2
    )
    text = "The dot: alerts of the scorecard.\nThey follow the expected loss."
    note(theme, left, 0.03, 0.12, text, ha="left")
    left.set(title="Ranking", xlim=(0, 1), ylim=(0, 1.01))
    left.set_xlabel("Recall")
    left.set_ylabel("Precision")
    for axis in (left.xaxis, left.yaxis):
        axis.set_major_formatter(percent)

    ends = (2e-5, 1)
    right.plot(ends, ends, color=theme.axis, lw=1.4)
    for name, _, color in names:
        rows = [row for row in model[name]["reliability"] if row["fraud"] > 0]
        predicted, observed = ([row[key] for row in rows] for key in ("predicted", "observed"))
        right.plot(predicted, observed, "o-", ms=6, lw=1.2, color=color, mec=theme.surface)
    right.set(title="Probabilities", xscale="log", yscale="log", xlim=ends, ylim=ends)
    ticks = [1e-4, 1e-3, 1e-2, 1e-1, 1]
    for axis in (right.xaxis, right.yaxis):
        axis.set_ticks(ticks, ["0.01%", "0.1%", "1%", "10%", "100%"])
        axis.set_minor_locator(NullLocator())
    right.set_xlabel("Predicted share of fraud")
    right.set_ylabel("Observed share of fraud")
    entries = [
        (f"{title} ({model[name]['test']['average_precision']:.3f})", color)
        for name, title, color in names
    ]
    legend(theme, figure, entries)
    return figure


@chart
def review_cost(theme: Theme) -> Figure:
    """What more work of the analysts brings."""
    rows = report("model")["review_costs"]
    figure, axes = panels(1, 1, height=3.2, head=0.12)
    alerts = [row["alerts_per_day"] for row in rows]
    stopped = [row["euros_stopped"] for row in rows]
    axes.plot(alerts, stopped, color=theme.blue, lw=THIN, marker="o", ms=7, mec=theme.surface)
    for row, across, up in zip(rows, alerts, stopped, strict=True):
        used = row["review_cost"] == report("model")["policy"]["review_cost"]
        text = f"€{row['review_cost']:g}" + (" (used here)" if used else "")
        note(theme, axes, across + 5, up - 0.012, text, ha="left", va="top", soft=not used)
    axes.set(xlim=(0, max(alerts) * 1.08), ylim=(min(stopped) - 0.06, 1))
    axes.yaxis.set_major_formatter(percent)
    axes.set_xlabel("Alerts per day")
    axes.set_ylabel("Fraud stopped, in euros")
    note(
        theme,
        axes,
        max(alerts) * 1.06,
        min(stopped) - 0.045,
        "Labels: cost of one review",
        ha="right",
    )
    return figure


@chart
def schemes(theme: Theme) -> Figure:
    """What the scorecard finds of each kind of fraud."""
    unseen = report("study")["unseen_scheme"]
    rows = [
        (row["scheme"], row["euros_stopped"] / row["euros"], row["recall"])
        for row in report("model")["schemes"]
    ]
    rows = sorted(rows, key=lambda row: -row[1])
    rows.append((unseen["scheme"], unseen["euros_stopped"] / unseen["euros"], unseen["recall"]))
    figure, both = panels(1, 2, height=3.6, head=0.4, sharey=True)
    for axes, title, column in zip(both, ("Of the euros", "Of the payments"), (1, 2), strict=True):
        axes.set(title=title, xlim=(0, 1.1), ylim=(len(rows) - 0.4, -0.6))
        for place, row in enumerate(rows):
            color = theme.orange if row[0] == unseen["scheme"] else theme.blue
            bar(axes, place, row[column], 16, color, across=True)
            note(
                theme, axes, row[column] + 0.015, place, f"{row[column]:.0%}", ha="left", soft=False
            )
        axes.set_xticks(np.arange(0, 1.1, 0.25))
        axes.xaxis.set_major_formatter(percent)
        axes.grid(visible=False, axis="y")
    names = [name.replace("_", " ").capitalize() for name, *_ in rows]
    names[-1] += "\n(not in the training)"
    both[0].set_yticks(range(len(rows)), names)
    figure.supxlabel(
        "Share of the fraud that raises an alert", fontsize=11, color=theme.soft, x=0.6
    )
    figure.subplots_adjust(left=0.2, wspace=0.1)
    return figure


@chart
def cold_start(theme: Theme) -> Figure:
    """Alerts while the profiles of the cards are empty or short."""
    cold = report("study")["cold_start"]
    figure, (left, right) = panels(1, 2, height=3.9)
    names = (
        ("trained_on_full_profiles", "Trees, trained on full profiles", theme.gray),
        ("trained_from_the_first_day", "Trees, trained from the first day", theme.green),
        ("scorecard", "Scorecard, trained from the first day", theme.blue),
    )
    days = np.arange(1, len(cold["days"]) + 1)
    for name, _, color in names:
        left.plot(days, cold["alerts"][name], color=color, lw=THIN)
        first = cold["alerts"][name][0]
        left.plot(1, first, "o", ms=7, color=color, clip_on=False, zorder=3)
    peak = cold["alerts"]["trained_on_full_profiles"][0]
    note(theme, left, 2.2, peak, f"{peak:,} alerts on the first day", ha="left", soft=False)
    left.set(title="A stream that starts with no history", xlim=(1, days[-1]), ylim=(0, None))
    left.set_xticks([1, 7, 14, 21, 28])
    left.set_xlabel("Day of the stream")
    left.set_ylabel("Alerts per day")
    left.yaxis.set_major_formatter(thousands)
    legend(theme, figure, [(title, color) for _, title, color in names])

    replays = [row for row in cold["replays"] if row["days"] % 7 == 0]
    top = max(row["alerts_per_day"] for row in replays) * 1.18
    right.set(title="A stream that first replays some days", ylim=(0, top))
    right.set_xlim(-0.6, len(replays) - 0.4)
    for place, row in enumerate(replays):
        bar(right, place, row["alerts_per_day"], 20, theme.blue)
        value = row["alerts_per_day"]
        note(theme, right, place, value + top * 0.03, f"{value:.0f}", soft=False)
    right.set_xticks(range(len(replays)), [str(row["days"]) for row in replays])
    right.set_xlabel("Days replayed before the week that counts")
    right.grid(visible=False, axis="x")
    return figure


@chart
def feature_groups(theme: Theme) -> Figure:
    """What each kind of feature adds."""
    rows = report("study")["feature_groups"]
    titles = {
        "payment": "The payment alone",
        "pace": "and the pace of the card",
        "habits": "and the habits of the cardholder",
        "relations": "and how long the card knows\nthe shop, device and country",
    }
    figure, axes = panels(1, 1, height=2.4, head=0.1)
    axes.set(xlim=(0, 1), ylim=(len(rows) - 0.4, -0.6))
    before = 0.0
    for place, row in enumerate(rows):
        value = row["average_precision"]
        bar(axes, place, value, 17, theme.blue, across=True)
        added = "" if place == 0 else f"  (+{value - before:.3f})"
        note(theme, axes, value + 0.012, place, f"{value:.3f}{added}", ha="left", soft=False)
        before = value
    axes.set_yticks(range(len(rows)), [titles[row["added"]] for row in rows])
    axes.set_xlabel("Average precision on the test days")
    axes.grid(visible=False, axis="y")
    figure.subplots_adjust(left=0.27)
    return figure


@chart
def curves(theme: Theme) -> Figure:
    """Points that the scorecard gives for the values of six features."""
    card = json.loads(SCORECARD.read_text())
    tables = {t["axes"][0]["feature"]: t for t in card["terms"] if len(t["axes"]) == 1}
    # A new relation has zero days. The logarithm has no place for them, so they go to the left.
    ages = ([3.6e-5, 1 / 1440, 1 / 24, 1, 14], ["new", "1 min", "1 h", "1 d", "14 d"])
    chosen = (
        ("device_days", "Time with the device", 2.6e-5, 14, *ages),
        ("shop_days", "Time with the shop", 2.6e-5, 14, *ages),
        (
            "hour_share",
            "Share of the time of day",
            0,
            0.6,
            [0, 0.2, 0.4],
            ["0%", "20%", "40%"],
        ),
        (
            "times_usual_amount",
            "Times the usual amount",
            0.05,
            60,
            [0.1, 1, 10],
            ["0.1", "1", "10"],
        ),
        ("payments_1h", "Payments in an hour", 0.5, 8.5, [1, 3, 5, 7], ["1", "3", "5", "7"]),
        ("travel_kmh", "Travel speed in km/h", 0.5, 2000, [1, 10, 100, 1000], None),
    )
    figure, grid = panels(2, 3, height=4.8, head=0.35, sharey=True)
    for axes, (name, title, low, high, ticks, names) in zip(np.ravel(grid), chosen, strict=True):
        cuts, points = tables[name]["axes"][0]["cuts"], tables[name]["points"][1:-1]
        edges = np.array([low, *[cut for cut in cuts if low < cut < high], high])
        middle = (edges[:-1] + edges[1:]) / 2
        steps = np.array(points)[np.searchsorted(cuts, middle, side="right")]
        axes.axhline(0, color=theme.axis, lw=1.2)
        for sign, color in ((1, theme.red), (-1, theme.green)):
            shade = np.where(steps * sign > 0, steps, 0)
            axes.stairs(shade, edges, fill=True, color=color, alpha=0.45, lw=0)
        axes.stairs(steps, edges, baseline=None, color=theme.ink, lw=1.4)
        axes.set_title(title, fontsize=11)
        axes.set_xlim(low, high)
        if low > 0 and high / low > 100:
            axes.set_xscale("log")
        axes.set_xticks(ticks, names or [f"{tick:,}" for tick in ticks])
        axes.xaxis.set_minor_locator(NullLocator())
    for row in grid:
        row[0].set_ylabel("Points")
    return figure


@chart
def importance(theme: Theme) -> Figure:
    """The mean size of the points of each part of the sum."""
    names = report("model")["importance"][:10]
    figure, axes = panels(1, 1, height=3.4, head=0.1)
    longest = names[0]["points"]
    axes.set(xlim=(0, longest * 1.12), ylim=(len(names) - 0.4, -0.6))
    for place, row in enumerate(names):
        bar(axes, place, row["points"], 14, theme.blue, across=True)
        note(theme, axes, row["points"] + longest * 0.012, place, f"{row['points']:.2f}", ha="left")
    titles = [_title(row["features"]) for row in names]
    axes.set_yticks(range(len(names)), titles)
    axes.set_xlabel("Mean size of the points")
    axes.grid(visible=False, axis="y")
    figure.subplots_adjust(left=0.33)
    return figure


@chart
def card_testing(theme: Theme) -> Figure:
    """Precision and recall of the rule for devices, by its limit."""
    rows = report("study")["card_testing"]
    figure, axes = panels(1, 1, height=3.5)
    cards = [row["cards"] for row in rows]
    for name, color in (("precision", theme.blue), ("recall", theme.orange)):
        values = [row[name] for row in rows]
        axes.plot(cards, values, color=color, lw=THIN, marker="o", ms=7, mec=theme.surface)
    axes.axvline(4, color=theme.ink, lw=1.2, ls=(0, (3, 3)))
    note(theme, axes, 4.06, 0.08, "used here", ha="left", soft=False)
    axes.set(xlim=(cards[0] - 0.2, cards[-1] + 0.2), ylim=(0, 1.05), xticks=cards)
    axes.yaxis.set_major_formatter(percent)
    axes.set_xlabel("Cards on one device within an hour that raise an alert")
    legend(theme, figure, (("Precision", theme.blue), ("Recall", theme.orange)))
    return figure


@chart
def labels(theme: Theme) -> Figure:
    """When the bank learns about fraud, and what that costs the model."""
    model = report("model")
    figure, (left, right) = panels(1, 2, height=3.4, head=0.4)
    delay = model["report_delay"]
    days, known = np.array(delay["days"]), np.array(delay["known"])
    left.plot(days, known, color=theme.orange, lw=THIN)
    for day in (1, 7, 28):
        value = float(np.interp(day, days, known))
        left.plot(day, value, "o", ms=8, color=theme.orange, mec=theme.surface, mew=2)
        note(theme, left, day + 0.9, value - 0.02, f"day {day}: {value:.0%}", ha="left", va="top")
    left.set(title="Frauds that the bank knows of", xlim=(0, 45), ylim=(0, 1))
    left.yaxis.set_major_formatter(percent)
    left.set_xlabel("Days after the payment")

    results = model["labels"]["boosted_trees"]
    rows = (
        ("Reports", results["reports"], theme.gray),
        ("Reports after\na review", results["reports_after_review"], theme.blue),
        ("The truth", results["truth"], theme.gray),
    )
    right.set(title="Average precision by source of labels", xlim=(0.77, 0.82))
    right.set_ylim(len(rows) - 0.4, -0.6)
    for place, (_, value, color) in enumerate(rows):
        right.plot(value, place, "o", ms=11, color=color)
        note(theme, right, value + 0.0018, place, f"{value:.3f}", ha="left", soft=False)
    right.set_yticks(range(len(rows)), [name for name, *_ in rows])
    right.grid(visible=False, axis="y")
    figure.subplots_adjust(wspace=0.42)
    return figure


@chart
def original_generator(theme: Theme) -> Figure:
    """What the generator of version 1 called fraud."""
    data = report("original_generator")
    share = np.arange(1, 100) / 100
    figure, axes = panels(1, 1, height=3.6, head=0.45)
    for kind, color in (("genuine", theme.blue), ("fraud", theme.orange)):
        real, synthetic = (
            data[kind][source]["percentiles"]["v14"] for source in ("real", "synthetic")
        )
        axes.plot(real, share, color=color, lw=THICK, alpha=0.35, solid_capstyle="round")
        axes.plot(synthetic, share, color=color, lw=THIN)
    axes.set(xlim=(-16, 3), ylim=(0, 1))
    note(theme, axes, -9.2, 0.37, "real fraud", ha="right", soft=False)
    text = "generated fraud, where the\ngenuine payments are"
    note(theme, axes, -1.9, 0.2, text, ha="right", soft=False)
    note(theme, axes, -15.7, 0.93, "broad: real, thin: generated", ha="left")
    legend(theme, figure, (("Genuine payments", theme.blue), ("Fraud", theme.orange)))
    axes.yaxis.set_major_formatter(percent)
    axes.set_xlabel("V14, the feature that tells real fraud apart best")
    axes.set_ylabel("Payments up to this value")
    return figure


@chart
def versions(theme: Theme) -> Figure:
    """What changed for whoever runs the system."""
    old, new = (json.loads((RESULTS / f"version-{n}.json").read_text()) for n in (1, 2))
    measures = (
        (
            "Payments scored per second",
            old["backlog"]["payments_per_second"],
            new["replay"]["payments_per_second"],
        ),
        (
            "Size of the three images in MB",
            sum(old["image_mb"].values()),
            sum(new["image_mb"].values()),
        ),
        (
            "Log in bytes per payment",
            old["log_bytes_per_payment"],
            new["log_bytes_per_payment"],
        ),
    )
    figure, columns = panels(1, len(measures), height=1.9, head=0.4)
    for axes, (title, before, after) in zip(columns, measures, strict=True):
        largest = max(before, after)
        axes.set(xlim=(0, largest * 1.32), ylim=(1.55, -0.55))
        axes.set_title(title, fontsize=11)
        for place, value, color in ((0, before, theme.gray), (1, after, theme.blue)):
            bar(axes, place, value, 18, color, across=True)
            text = f"{value:,.0f}" if value >= 1 else f"{value:.2f}"
            note(theme, axes, value + largest * 0.03, place, text, ha="left", soft=False)
        axes.set_yticks([0, 1], ["version 1", "version 2"])
        axes.set_xticks([])
        axes.spines["bottom"].set_visible(False)
        axes.grid(visible=False)
    figure.subplots_adjust(bottom=0.06, wspace=0.42)
    return figure


@chart
def crash(theme: Theme) -> Figure:
    """How long payments wait for their score when the scoring service dies and comes back."""
    seconds = 3
    runs = {
        "Its Python processes killed": ("workers", "KILL"),
        "The container killed": ("scoring", "KILL"),
        "Stopped in order": ("scoring", "TERM"),
    }
    waits = {
        (run["container"], run["signal"]): run["waits_ms"][: 10 * seconds]
        for run in json.loads((RESULTS / "version-2.json").read_text())["crashes"]
    }
    longest = max(wait for run in runs.values() for wait in waits[run] if wait is not None)
    figure, row = panels(1, 3, height=2.7, head=0.4, sharey=True)
    for axes, (title, run) in zip(row, runs.items(), strict=True):
        axes.set(title=title, xlim=(0, seconds), ylim=(0, longest * 1.1), xticks=range(seconds + 1))
        axes.set_xlabel("Seconds after the signal")
        for tenth, wait in enumerate(waits[run]):
            if wait is not None:
                color = theme.orange if wait > 100 else theme.blue
                bar(axes, tenth / 10 + 0.05, wait, 6, color)
    row[0].set_ylabel("Wait in ms")
    row[0].yaxis.set_major_formatter(thousands)
    return figure


# The changes of the lab in the order of docs/monitoring-lab.md
FAMILIES = (
    (
        "Data drift",
        (
            ("online_shopping", "Shopping moves online"),
            ("price_rise", "Prices rise"),
            ("travel_season", "The holidays begin"),
            ("new_customers", "New customers arrive"),
        ),
    ),
    (
        "Concept drift",
        (
            ("careful_fraudsters", "Fraudsters learn"),
            ("remote_access", "A new kind of fraud"),
            ("game_credits", "A new habit"),
        ),
    ),
    ("Label shift", (("fraud_wave", "A wave of fraud"),)),
    (
        "Broken data",
        (("missing_devices", "Devices go missing"), ("amounts_in_cents", "Cents for euros")),
    ),
    (
        "Trouble with the labels",
        (("slow_reports", "Reports pile up"), ("lost_reports", "Reports get lost")),
    ),
)


def monitoring_study() -> dict[str, Any]:
    return json.loads((RESULTS / "monitoring.json").read_text())


@chart
def detection(theme: Theme) -> Figure:
    """On which day the monitoring named the cause of each change, for six banks."""
    changes = {
        (row["kind"], row["shape"], row["strength"]): row["days"]
        for row in monitoring_study()["changes"]
    }
    figure, (left, right) = panels(1, 2, height=7.6, head=0.95, sharey=True, width_ratios=(1, 0.62))
    never = 16
    tints = (1.0, 0.6, 0.32) if theme.name == "light" else (1.0, 0.68, 0.46)
    names, y = [], 0.0
    for family, kinds in FAMILIES:
        at = {"transform": left.get_yaxis_transform(), "ha": "right", "va": "center"}
        left.text(-0.019, y - 0.76, family, weight="bold", size=10, color=theme.soft, **at)
        for kind, title in kinds:
            names.append((y, title))
            for offset, strength, tint in zip(
                (-0.27, 0, 0.27), (1.0, 0.5, 0.25), tints, strict=True
            ):
                _bubbles(theme, left, y + offset, changes[kind, "sudden", strength], tint, never)
            _bubbles(theme, right, y, changes[kind, "gradual", 1.0], 1.0, never)
            y += 1
        y += 0.72
    for axes, title in ((left, "Starts on one day"), (right, "Grows for 14 days")):
        axes.set(title=title, xlim=(0.2, 17), ylim=(y - 1.1, -1.05))
        axes.set_xticks([1, 3, 5, 7, 9, 11, 13, never], [*range(1, 14, 2), "not\nfound"])
        axes.set_xlabel("Day of the first right verdict", x=0.42)
        axes.axvline(15, color=theme.axis, lw=1, ls=(0, (2, 3)))
        axes.grid(visible=False, axis="y")
    left.set_yticks([place for place, _ in names], [title for _, title in names])
    left.tick_params(axis="y", labelcolor=theme.ink)
    handles = [
        mpl.lines.Line2D(
            [], [], ls="", marker="o", ms=9, color=theme.blue, alpha=tint, mec="none", label=name
        )
        for name, tint in zip(("full strength", "half", "a quarter"), tints, strict=True)
    ]
    handles += [
        mpl.lines.Line2D(
            [], [], ls="", marker="o", ms=_wide(banks), color=theme.gray, mec="none", label=name
        )
        for banks, name in ((1, "one bank"), (6, "six banks"))
    ]
    figure.legend(
        handles=handles,
        loc="upper left",
        bbox_to_anchor=(0.2, 1.0),
        ncols=5,
        frameon=False,
        handletextpad=0.3,
        columnspacing=1.6,
        labelcolor=theme.ink,
    )
    figure.subplots_adjust(left=0.215, wspace=0.08, bottom=0.095)
    return figure


def _wide(banks: int) -> float:
    """The width of a dot in points. Its area grows with the number of banks."""
    return 4.6 * banks**0.5


def _bubbles(
    theme: Theme, axes: Axes, y: float, days: Sequence[int | None], tint: float, never: float
) -> None:
    for day in set(days):
        axes.plot(
            never if day is None else day,
            y,
            marker="o",
            ms=_wide(list(days).count(day)),
            color=theme.blue,
            alpha=tint,
            mec="none",
        )


@chart
def estimate(theme: Theme) -> Figure:
    """The recall that the scores promise, the one of the reports and the true one."""
    study = monitoring_study()
    rows = [("Nothing changes", study["calm"])]
    full = {
        row["kind"]: row
        for row in study["changes"]
        if (row["shape"], row["strength"]) == ("sudden", 1)
    }
    rows += [(title, full[kind]) for _, kinds in FAMILIES for kind, title in kinds]
    figure, axes = panels(1, 1, height=5.0, head=0.45)
    for place, (_, row) in enumerate(rows):
        truth, promised = row["model"]["recall"], row["seen"]["estimated_recall"]
        told = row["seen"]["share_with_alert"]
        axes.plot([truth, promised], [place, place], color=theme.axis, lw=THIN, zorder=1)
        axes.plot(truth, place, "o", ms=9, color=theme.gray, mec=theme.surface, zorder=2)
        if row["seen"]["cards_reported"] > 0.2:
            axes.plot(told, place, "D", ms=7, color=theme.orange, mec=theme.surface, zorder=3)
        axes.plot(promised, place, "o", ms=9, color=theme.blue, mec=theme.surface, zorder=4)
    axes.set(xlim=(-0.015, 1), ylim=(len(rows) - 0.4, -0.6))
    axes.set_yticks(range(len(rows)), [title for title, _ in rows])
    axes.tick_params(axis="y", labelcolor=theme.ink)
    axes.xaxis.set_major_formatter(percent)
    axes.set_xlabel("Share of the fraud that the scorecard finds")
    axes.grid(visible=False, axis="y")
    marks = (("true", "o", theme.gray), ("estimated from the scores", "o", theme.blue))
    marks += (("among the reported cards", "D", theme.orange),)
    figure.legend(
        handles=[
            mpl.lines.Line2D([], [], ls="", marker=mark, ms=8, color=color, mec="none", label=name)
            for name, mark, color in marks
        ],
        loc="upper left",
        bbox_to_anchor=(0.2, 1.0),
        ncols=3,
        frameon=False,
        handletextpad=0.3,
        labelcolor=theme.ink,
    )
    figure.subplots_adjust(left=0.215)
    return figure


@chart
def hourly_watch(theme: Theme) -> Figure:
    """A day with fewer payments: what the hourly watch sees, and when it writes."""
    fault = monitoring_study()["fault"]
    first = datetime.fromisoformat(fault["first_hour"])

    def place(time: str) -> float:
        return (datetime.fromisoformat(time) - first) / timedelta(hours=1)

    edges = np.arange(len(fault["payments"]) + 1)
    figure, (top, bottom) = panels(2, 1, height=5.5, sharex=True, height_ratios=(2.3, 1))
    figure.subplots_adjust(hspace=0.3)
    begins, ends = place(fault["begins"]), place(fault["ends"])
    for axes in (top, bottom):
        axes.axvspan(begins, ends, color=theme.orange, alpha=0.1, lw=0)
        axes.grid(visible=False, axis="x")
    top.stairs(fault["usual"], edges, baseline=None, color=theme.gray, lw=5, alpha=0.4)
    top.stairs(fault["payments"], edges, baseline=None, color=theme.blue, lw=THIN)
    highest = 4200
    top.set(title="Payments per hour", xlim=(0, edges[-1]), ylim=(0, highest))
    top.yaxis.set_major_formatter(thousands)
    top.set_yticks([0, 1000, 2000, 3000])
    titles = {False: "fewer payments since", True: "back at the usual level since"}
    for message in fault["messages"]:
        since, after = place(message["since"]), place(message["after"])
        color = theme.green if message["is_back"] else theme.orange
        y = highest * 0.91
        top.plot([since, after], [y, y], color=color, lw=THIN, solid_capstyle="butt")
        for axes in (top, bottom):
            axes.axvline(after, color=color, lw=1.4, ls=(0, (3, 3)))
        top.plot(after, y, "o", ms=8, color=color, mec=theme.surface, mew=1.5)
        note(theme, top, after + 0.9, y + 130, f"Message at {message['after'][11:16]}", ha="left")
        text = f"{titles[message['is_back']]} {message['since'][11:16]}"
        note(theme, top, after + 0.9, y - 190, text, ha="left", soft=False)
    known = [(hour, sum_) for hour, sum_ in enumerate(fault["evidence"]) if sum_ is not None]
    bottom.stairs(
        [sum_ for _, sum_ in known],
        [hour for hour, _ in known] + [known[-1][0] + 1],
        fill=True,
        color=theme.green,
        alpha=0.55,
        lw=0,
    )
    bottom.axhline(25, color=theme.ink, lw=1.2, ls=(0, (3, 3)))
    note(theme, bottom, 0.5, 31.5, "enough from here on", ha="left")
    text = "zero while the fault explains\neach hour better"
    note(theme, bottom, begins + 4.9, 12, text, ha="left")
    bottom.set(title="Evidence that the usual level is back", ylim=(0, 62), yticks=[0, 25, 50])
    hours = [hour for hour in edges if (first + timedelta(hours=int(hour))).hour % 12 == 0]
    times = [first + timedelta(hours=int(hour)) for hour in hours]
    bottom.set_xticks(hours, [f"{time:%a} {time.hour}:00" for time in times])
    entries = (("usual for the hour", theme.gray), ("this bank", theme.blue))
    legend(theme, figure, (*entries, ("the fault", theme.orange)))
    return figure


@chart
def one_point(theme: Theme) -> Figure:
    """What one more point does to a low, a medium and a high probability."""
    figure, axes = panels(1, 1, height=4.3, head=0.12)
    low, high = -7.4, 5.4
    points = np.linspace(low, high, 500)
    levels = (
        (0, 0.05, theme.green, "low risk, below 5%"),
        (0.05, 0.5, theme.amber, "medium risk"),
        (0.5, 1, theme.red, "high risk, from 50% on"),
    )
    for bottom, top, color, name in levels:
        axes.axhspan(bottom, top, color=color, alpha=0.13, lw=0)
        note(theme, axes, high - 0.15, (bottom + top) / 2, name, ha="right")
    axes.plot(points, 1 / (1 + np.exp(-points)), color=theme.ink, lw=2.2)
    for before in (0.01, 0.2, 0.5, 0.95):
        x = np.log(before / (1 - before))
        after = 1 / (1 + np.exp(-x - 1))
        axes.plot([x, x + 1], [before, before], color=theme.gray, lw=THIN)
        axes.plot([x + 1, x + 1], [before, after], color=theme.blue, lw=4, solid_capstyle="butt")
        axes.plot(x, before, "o", ms=7, color=theme.ink, mec=theme.surface)
        gain = 100 * (after - before)
        text = f"+{gain:.1f}" if gain < 10 else f"+{gain:.0f}"
        text, middle = f"{text} percentage points", (before + after) / 2
        if before < 0.05:  # There is no room beside a step so close to the edge.
            note(theme, axes, x + 0.5, 0.085, text, soft=False)
        elif before < 0.9:
            note(theme, axes, x + 1.1, middle, text, ha="left", soft=False)
            note(theme, axes, x + 0.5, before - 0.035, "one point")
        else:
            note(theme, axes, x + 0.85, before - 0.045, text, soft=False)
    ticks = range(-6, 5, 2)
    axes.set(xlim=(low, high), ylim=(0, 1))
    shares = [1 / (1 + np.exp(-tick)) for tick in ticks]
    axes.set_xticks(
        ticks,
        [
            (f"+{tick}" if tick > 0 else f"{tick}".replace("-", "\N{MINUS SIGN}"))
            + (f"\n{share:.1%}" if share < 0.02 else f"\n{share:.0%}")
            for tick, share in zip(ticks, shares, strict=True)
        ],
    )
    axes.set_yticks([0, 0.05, 0.25, 0.5, 0.75, 1])
    axes.yaxis.set_major_formatter(percent)
    axes.grid(visible=False)
    axes.set_xlabel("Sum of the points, and the probability that it stands for")
    axes.set_ylabel("Probability of fraud")
    figure.subplots_adjust(bottom=0.19)
    return figure


@chart
def lessons(theme: Theme) -> Figure:
    """What changes at the bank on each day of a lesson, from the files in `scenarios`."""
    sys.path.insert(0, str(ROOT / "data_synthesizer/src"))
    from data_synthesizer.changes import KINDS, Change

    colors = {
        "purchases": theme.blue,
        "attacks": theme.orange,
        "messages": theme.green,
        "reports": theme.gray,
    }
    touched = {
        "data drift": "purchases",
        "concept drift": "attacks",
        "label shift": "attacks",
        "broken data": "messages",
        "label trouble": "reports",
    }
    parts = {kind.name: touched[kind.family] for kind in KINDS} | {"game_credits": "purchases"}
    names = {kind.name: kind.title for kind in KINDS}
    files = [yaml.safe_load(one.read_text()) for one in sorted((ROOT / "scenarios").glob("*.yaml"))]
    files = [one for one in files if one.get("skip_days")]
    longest = max(one["skip_days"] for one in files)
    figure, axes = panels(1, 1, height=5.3, head=0.45)
    for row, lesson in enumerate(files):
        base, tall = row + 0.36, 0.72
        days = np.arange(1, lesson["skip_days"] + 1)
        axes.plot([0.5, days[-1] + 0.5], [base, base], color=theme.axis, lw=1.4, zorder=3)
        note(theme, axes, days[-1] + 0.68, row, f"{days[-1]} days", ha="left")
        changes = lesson.get("changes", [])
        for number, one in enumerate(changes):
            change = Change(
                one["kind"],
                one.get("first_day", 1),
                one.get("strength", 1.0),
                one.get("shape", "sudden"),
                one.get("days", 14),
                one["last_day"] + 1 if "last_day" in one else None,
            )
            share = tall / len(changes)
            foot = base - number * share
            heights = [foot - share * change.level(int(day)) for day in days]
            axes.stairs(
                heights,
                [*(days - 0.5), days[-1] + 0.5],
                baseline=foot,
                fill=True,
                color=colors[parts[change.kind]],
                alpha=0.5,
                lw=0,
            )
            if len(changes) > 1:
                text = names[change.kind]
                note(theme, axes, days[-1] + 0.35, foot - share / 2, text, ha="right", soft=False)
    axes.set(xlim=(0.5, longest + 1.8), ylim=(len(files) - 0.45, -0.55))
    axes.set_yticks(range(len(files)), [one["title"] for one in files])
    axes.tick_params(axis="y", labelcolor=theme.ink)
    axes.set_xticks(range(1, longest + 1))
    axes.set_xlabel("Day of the lesson")
    axes.grid(visible=False, axis="y")
    legend(theme, figure, [(f"changes the {name}", color) for name, color in colors.items()])
    figure.subplots_adjust(left=0.2)
    return figure


def cases_study() -> dict[str, Any]:
    return json.loads((RESULTS / "cases.json").read_text())


@chart
def orders(theme: Theme) -> Figure:
    """What an analyst finds in a day, by the order of the queue and the number of reviews."""
    study = cases_study()["orders"]
    names = {
        "level": "Risk level, then loss",
        "risk": "Highest risk",
        "loss": "Largest expected loss",
        "newest": "Newest",
    }
    figure, axes = panels(1, 2, height=5.2, head=0.42, sharey=True)
    kinds = (
        (axes[0], "fraud", "Frauds found in a day", "{:.1f}", 36),
        (axes[1], "euros", "Amount of these frauds", "€{:,.0f}", 4400),
    )
    step = len(names) + 1.5
    for panel, _, title, _, most in kinds:
        panel.set(title=title, xlim=(0, most), ylim=(len(study["reviews"]) * step - 1.35, -1.25))
        panel.grid(visible=False)
        panel.tick_params(axis="x", labelbottom=False)
        panel.spines["bottom"].set_visible(False)
    places = []
    for group, (reviews, found) in enumerate(study["reviews"].items()):
        top = group * step
        axes[0].text(
            -0.02,
            top - 0.95,
            f"{reviews} reviews a day",
            transform=axes[0].get_yaxis_transform(),
            ha="right",
            va="center",
            weight="bold",
            color=theme.ink,
        )
        for place, order in enumerate(names):
            places.append((top + place, names[order]))
            for panel, what, _, write, most in kinds:
                value = found[order][what] / study["days"]
                bar(
                    panel,
                    top + place,
                    value,
                    11,
                    theme.blue if order == "level" else theme.gray,
                    across=True,
                )
                note(
                    theme,
                    panel,
                    value + most * 0.012,
                    top + place,
                    write.format(value),
                    ha="left",
                    soft=order != "level",
                )
    axes[0].set_yticks([y for y, _ in places], [name for _, name in places])
    axes[0].tick_params(axis="y", labelcolor=theme.ink)
    figure.subplots_adjust(left=0.2, wspace=0.06, bottom=0.02)
    return figure


@chart
def second_opinion(theme: Theme) -> Figure:
    """How often an alert was fraud, by the level of the scorecard and of the second model."""
    study = cases_study()["opinions"]
    colors = {"low": theme.green, "medium": theme.amber, "high": theme.red}
    figure, axes = panels(1, 1, height=4.3, head=0.45)
    places, step = [], len(colors) + 1.5
    for group, level in enumerate(colors):
        whole, top = study["levels"][level], group * step
        mean = whole["fraud"] / whole["alerts"]
        axes.plot([mean, mean], [top - 0.45, top + 2.45], color=theme.axis, lw=THIN, zorder=1)
        axes.text(
            -0.018,
            top - 0.95,
            f"Score {level}",
            transform=axes.get_yaxis_transform(),
            ha="right",
            va="center",
            weight="bold",
            color=theme.ink,
        )
        for place, (answer, color) in enumerate(colors.items()):
            one = study["second"][level][answer]
            share, (low, high) = one["fraud"] / one["alerts"], wilson(one["fraud"], one["alerts"])
            y = top + place
            places.append((y, f"second model {answer}"))
            axes.plot([low, high], [y, y], color=color, lw=THIN, alpha=0.55, zorder=2)
            axes.plot(share, y, "o", ms=9, color=color, mec=theme.surface, zorder=3)
            note(theme, axes, 1.1, y, f"{share:.1%}", ha="right", soft=False)
            note(theme, axes, 1.23, y, f"{one['alerts']:,}", ha="right")
    note(theme, axes, 1.1, -0.95, "fraud", ha="right")
    note(theme, axes, 1.23, -0.95, "alerts", ha="right")
    axes.set(xlim=(0, 1), ylim=(len(colors) * step - 1.1, -1.4))
    axes.set_yticks([y for y, _ in places], [name for _, name in places])
    axes.tick_params(axis="y", labelcolor=theme.soft)
    axes.set_xticks([0, 0.25, 0.5, 0.75, 1])
    axes.xaxis.set_major_formatter(percent)
    axes.set_xlabel("Share of the alerts that were fraud")
    axes.grid(visible=False, axis="y")
    handles = [
        mpl.lines.Line2D([], [], color=theme.axis, lw=THIN, label="all alerts with this score"),
        mpl.lines.Line2D(
            [], [], color=theme.gray, lw=THIN, marker="o", ms=8, label="with this second answer"
        ),
    ]
    figure.legend(
        handles=handles,
        loc="upper left",
        bbox_to_anchor=(0.2, 1.0),
        ncols=2,
        frameon=False,
        labelcolor=theme.ink,
    )
    figure.subplots_adjust(left=0.215, right=0.81)
    return figure


@chart
def ranges(theme: Theme) -> Figure:
    """Ranges around the scores of some alerts, and the true probability that they should hold.

    The axis is in log-odds, where a range of a low score is as easy to see as one of 50%.
    """
    data = report("catboost")["ranges"]
    figure, axes = panels(1, 2, height=4.3, head=0.82, sharey=True)
    titles = {"virtual_ensembles": "Ten virtual ensembles", "eight_models": "Eight models"}
    for panel, (name, title) in zip(axes, titles.items(), strict=True):
        examples = np.clip(np.array(data[name]["examples"]), 0.0005, 0.9995)
        low, truth, high = np.log(examples / (1 - examples)).T
        places = np.arange(len(truth))
        holds = (low <= truth) & (truth <= high)
        panel.plot(places, truth, color=theme.gray, lw=THIN, zorder=1)
        for some, color in ((holds, theme.blue), (~holds, theme.orange)):
            panel.vlines(places[some], low[some], high[some], color=color, lw=3.2, zorder=2)
        panel.set_title(f"{title}: {data[name]['holds_the_truth']:.0%} hold the truth")
        panel.set(xlim=(-1, len(truth)), xlabel="60 alerts, from the lowest probability on")
        panel.set_xticks([])
        panel.grid(visible=False, axis="x")
    shown = (0.01, 0.1, 0.5, 0.9, 0.99)
    axes[0].set_yticks([np.log(one / (1 - one)) for one in shown], [f"{one:.0%}" for one in shown])
    legend(
        theme,
        figure,
        [
            ("true probability", theme.gray),
            ("range that holds it", theme.blue),
            ("range that misses it", theme.orange),
        ],
    )
    figure.subplots_adjust(wspace=0.08)
    return figure


def wilson(hits: int, of: int) -> tuple[float, float]:
    """The range that holds a share with a confidence of 95%.

    Wilson (1927), Probable Inference, the Law of Succession, and Statistical Inference,
    https://doi.org/10.1080/01621459.1927.10502953
    """
    z, share = 1.96, hits / of
    middle, root = share + z * z / (2 * of), (share * (1 - share) / of + (z / (2 * of)) ** 2) ** 0.5
    return tuple((middle + side * z * root) / (1 + z * z / of) for side in (-1, 1))


def panels(
    rows: int, columns: int, height: float, head: float = 0.72, **how: Any
) -> tuple[Figure, Any]:
    """`head` is the room above the axes, in inches: 0.72 fits a legend and a title."""
    figure = Figure(figsize=(WIDTH, height))
    axes = figure.subplots(rows, columns, **how)
    figure.subplots_adjust(
        left=0.085,
        right=0.965,
        bottom=0.55 / height,
        top=1 - head / height,
        hspace=0.55,
        wspace=0.24,
    )
    return figure, axes


def both(theme: Theme, axes: Axes, real: Sequence[Any], simulated: Sequence[Any]) -> None:
    """The real numbers as a broad line and the simulated ones as a thin line on it."""
    for across, up in real:
        axes.plot(across, up, color=theme.gray, lw=THICK, alpha=0.45, solid_capstyle="round")
    for across, up in simulated:
        axes.plot(across, up, color=theme.blue, lw=THIN)


def bar(
    axes: Axes, place: float, value: float, thick: float, color: str, *, across: bool = False
) -> None:
    """A bar from zero with a round end. `thick` is in points, so set the limits first."""
    figure = axes.figure
    scale = figure.dpi / 72
    to_data = axes.transData.inverted().transform
    zero, end = axes.transData.transform(
        [(0, place), (value, place)] if across else [(place, 0), (place, value)]
    )
    half, radius = thick * scale / 2, 3.5 * scale
    along = 0 if across else 1
    length = end[along] - zero[along]
    radius = min(radius, max(length, 0))
    # Corners in pixels along and across the bar, turned into the axes' own units.
    path = [(0, -half), (length - radius, -half), (length, -half), (length, -half + radius)]
    path += [
        (length, half - radius),
        (length, half),
        (length - radius, half),
        (0, half),
        (0, -half),
    ]
    kinds = [Outline.MOVETO, Outline.LINETO, Outline.CURVE3, Outline.CURVE3, Outline.LINETO]
    kinds += [Outline.CURVE3, Outline.CURVE3, Outline.LINETO, Outline.CLOSEPOLY]
    corners = [
        (zero[0] + a, zero[1] + b) if across else (zero[0] + b, zero[1] + a) for a, b in path
    ]
    axes.add_patch(PathPatch(Outline(to_data(corners), kinds), fc=color, ec="none", lw=0))


def note(
    theme: Theme, axes: Axes, x: float, y: float, text: str, *, soft: bool = True, **how: Any
) -> None:
    how = {"ha": "center", "va": "center"} | how
    axes.text(x, y, text, color=theme.soft if soft else theme.ink, **how)


def legend(theme: Theme, figure: Figure, entries: Sequence[tuple[str, str]]) -> None:
    """One row above the panels: a short line in the color, the name in ink."""
    handles = [
        mpl.lines.Line2D([], [], color=color, lw=4, solid_capstyle="round") for _, color in entries
    ]
    figure.legend(
        handles,
        [name for name, _ in entries],
        loc="upper left",
        bbox_to_anchor=(0.076, 1.0),
        ncols=len(entries),
        frameon=False,
        handlelength=1.1,
        columnspacing=1.8,
        labelcolor=theme.ink,
    )


percent = FuncFormatter(lambda value, _: f"{value:.0%}")
thousands = FuncFormatter(lambda value, _: f"{value:,.0f}")


def _title(features: Sequence[str]) -> str:
    sys.path.insert(0, str(ROOT))
    from fraud_prevention_pipeline.explanations import NAMES

    names = [NAMES[name] for name in features]
    return names[0] if len(names) == 1 else f"{names[0]} and {names[1][0].lower()}{names[1][1:]}"


def style(theme: Theme) -> dict[str, Any]:
    return {
        "font.family": list(FONTS),
        "font.size": 11,
        "text.color": theme.ink,
        "axes.labelcolor": theme.soft,
        "axes.edgecolor": theme.axis,
        "axes.facecolor": "none",
        "axes.titlesize": 12,
        "axes.titleweight": "bold",
        "axes.titlelocation": "left",
        "axes.titlepad": 9,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.spines.left": False,
        "axes.grid": True,
        "axes.axisbelow": True,
        "grid.color": theme.grid,
        "grid.linewidth": 0.8,
        "figure.facecolor": "none",
        "savefig.facecolor": "none",
        "xtick.color": theme.axis,
        "ytick.color": theme.axis,
        "xtick.labelcolor": theme.soft,
        "ytick.labelcolor": theme.soft,
        "xtick.major.size": 0,
        "ytick.major.size": 0,
        "xtick.major.pad": 6,
        "ytick.major.pad": 6,
        "svg.fonttype": "none",
        "svg.hashsalt": "fraud",
    }


def main() -> None:
    names = sys.argv[1:] or list(CHARTS)
    logging.getLogger("matplotlib.font_manager").setLevel(logging.ERROR)  # no list of absent fonts
    for theme in THEMES:
        with mpl.rc_context(style(theme)):
            for name in names:
                path = IMAGES / "charts" / f"{name.replace('_', '-')}-{theme.name}.svg"
                path.parent.mkdir(parents=True, exist_ok=True)
                CHARTS[name](theme).savefig(path, metadata={"Date": None})


if __name__ == "__main__":
    main()
