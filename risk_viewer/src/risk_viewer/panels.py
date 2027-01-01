"""Parts of a page that no widget of Streamlit shows, written as HTML.

They hold text and tables, so a screen reader gets what the eye gets. Color repeats what a
word, a sign or a place already says (WCAG 2.2, success criterion 1.4.1,
https://www.w3.org/WAI/WCAG22/Understanding/use-of-color.html).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import fields
from functools import cache
from html import escape
from math import floor, log10
from pathlib import Path

from fraud_prevention_pipeline import risk
from risk_viewer.charts import Colors

MINUS = "\N{MINUS SIGN}"
# The part of a level's color in the background of a cell.
CELL = 0.25


def soft(colors: Colors) -> float:
    """The part of a level's color in the background of a panel. A dark surface takes more."""
    return 0.13 if colors.surface == "#ffffff" else 0.2


@cache
def styles() -> str:
    """The style sheet of all panels, for the head of the page."""
    return f"<style>{Path(__file__).with_name('panels.css').read_text()}</style>"


def percent(value: float) -> str:
    """A probability or a share, with more places where it is small."""
    return f"{value:.1%}" if value >= 0.01 else f"{value:.2%}" if value >= 0.0001 else "<0.01%"


def levels(seen: Mapping[str, float], colors: Colors) -> str:
    """The three colors, and the share of the payments of each that were reported as fraud."""
    items = []
    for level, end in _ranges():
        low, high = f"{level.start:.0%}", f"{end:.0%}"
        reach = (
            f"below {high}"
            if not level.start
            else f"from {low}"
            if end == 1
            else f"{low} to {high}"
        )
        fraud = (
            f"<small>{percent(seen[level.name])} reported as fraud</small>"
            if level.name in seen
            else ""
        )
        items.append(
            f'<span style="--level: {colors.level(level)}"><i></i>'
            f"<b>{level.name.capitalize()}</b> {reach} {fraud}</span>"
        )
    return _panel(f'<div class="levels">{"".join(items)}</div>', colors)


def _ranges() -> list[tuple[risk.Level, float]]:
    """Each level and the probability at which it ends."""
    ends = [*(level.start for level in risk.LEVELS[1:]), 1.0]
    return list(zip(risk.LEVELS, ends, strict=True))


def probability(value: float, loss: str, closest: Mapping[str, int], colors: Colors) -> str:
    """The probability of fraud, as a number, as a lamp and as a place on the scale.

    `closest` counts what became of the payments with the closest probability. Counts are
    understood better than probabilities: 16 of 24 physicians found the right answer with them,
    1 of 24 without (Hoffrage et al. 2000, https://doi.org/10.1126/science.290.5500.2261).
    """
    level = risk.level(value)
    lamps = "".join(
        f"<i{' class=on' if one is level else ''}></i>" for one in reversed(risk.LEVELS)
    )
    zones = "".join(
        f'<span style="flex: {end - one.start}; background: {colors.level(one)}"></span>'
        for one, end in _ranges()
    )
    ticks = "".join(
        f'<em style="left: {100 * at:g}%">{at:.0%}</em>'
        for at in (*(one.start for one in risk.LEVELS), 1)
    )
    outcome = (
        f"<small>Of the {closest['payments']} payments with the closest probability, "
        f"{closest['fraud']} were reported as fraud</small>"
        if closest
        else ""
    )
    return _panel(
        f'<div class="risk">'
        f'<div class="light" aria-hidden="true">{lamps}</div>'
        f'<div class="number">{escape(percent(value))}</div>'
        f'<div class="words"><b>{level.name.capitalize()} probability of fraud</b>'
        f"{outcome}</div>"
        f'<div class="loss"><small>Expected loss</small><b>{escape(loss)}</b></div>'
        f'<div class="scale" aria-hidden="true">{zones}'
        f'<div class="here" style="left: {100 * value:.1f}%"></div>{ticks}</div>'
        f"</div>",
        colors,
        level=colors.level(level),
        soft=colors.tint(level, soft(colors)),
        edge=f"color-mix(in srgb, {colors.level(level)} 30%, transparent)",
    )


def reasons(
    rows: Sequence[tuple[str, float]], rest: Sequence[float], start: float, colors: Colors
) -> str:
    """What each feature adds to the probability, in percentage points, and the sum of it all.

    `rest` are the points of the features without a bar of their own.

    All bars start at the same line, so the eye compares the places where they end. That is more
    precise than comparing lengths (Franconeri et al. 2021,
    https://doi.org/10.1177/15291006211051956). In a waterfall each bar starts where another
    ends. People understand both equally well (Collaris et al. 2026,
    https://doi.org/10.1177/14738716261434842), and a team at a bank writes that waterfalls
    "slow down alert triage" (Zhang et al. 2026, section 2.2, https://arxiv.org/abs/2607.17586).
    """
    drawn = [*(points for _, points in rows), sum(rest)]
    low, high = min(0.0, *drawn), max(0.0, *drawn)
    span = (high - low) or 1
    zero = -100 * low / span
    places = decimals(max(high, -low))

    def row(text: str, points: float, kind: str = "") -> str:
        left = zero + 100 * min(points, 0) / span
        side = "raises" if points > 0 else "lowers"
        return (
            f'<tr class="{side}{kind}"><th scope="row" title="{escape(text)}">{escape(text)}</th>'
            f'<td class="track"><i style="--from: {left:.2f}%; --size: '
            f'{100 * abs(points) / span:.2f}%"></i></td>'
            f'<td class="number">{signed(points, places)}</td></tr>'
        )

    every = [*(points for _, points in rows), *rest]
    up, down = (sum(points for points in every if (points > 0) is side) for side in (True, False))
    body = "".join(row(*one) for one in rows)
    if rest:
        body += row(f"{len(rest)} other features", sum(rest), " rest")
    return _panel(
        '<div class="reasons"><table><thead><tr><th scope="col">Reason</th>'
        '<th scope="col"><div class="sides"><span class="less">← lowers</span>'
        '<span class="more">raises →</span></div></th>'
        '<th scope="col" class="number">Percentage points</th></tr></thead>'
        f"<tbody>{body}</tbody></table>"
        f'<div class="sum"><span>{start:.{places}f}%<small> for an average payment</small></span>'
        f'<span><i class="up"></i>{signed(up, places)}<small> raised</small></span>'
        f'<span><i class="down"></i>{signed(-abs(down), places)}<small> lowered</small></span>'
        f"<span>= <b>{start + up + down:.{places}f}%</b></span></div></div>",
        colors,
        zero=f"{zero:.2f}%",
    )


def decimals(largest: float) -> int:
    """Enough places for two digits of the largest number."""
    return 1 if largest >= 1 else min(4, 1 - floor(log10(largest))) if largest > 0 else 1


def signed(points: float, places: int) -> str:
    sign = MINUS if points <= 0 else "+"
    return f"{sign}{abs(points):.{places}f}"


def _panel(content: str, colors: Colors, **extra: str) -> str:
    named = {field.name.replace("_", "-"): getattr(colors, field.name) for field in fields(colors)}
    named |= {"raises": colors.raises, "lowers": colors.lowers}
    variables = "; ".join(f"--{name}: {value}" for name, value in (named | extra).items())
    return f'<div class="panel" style="{variables}">{content}</div>'
