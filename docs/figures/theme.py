"""Colors and fonts of every figure, in a light and a dark version.

Blue stands for payments, orange for fraud and alerts, green for devices, gray for version 1
and for everything that only supports the rest. Where a figure is about the probability of one
payment, it has the colors of the dashboard: red raises the probability and green lowers it.
Violet marks an unusual payment, which is no level of risk.
Each set was checked against its background for contrast and color blindness.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

ICONS = Path(__file__).with_name("icons")
IMAGES = Path(__file__).resolve().parents[1] / "images"

FONTS = ("Helvetica Neue", "Helvetica", "Arial", "Liberation Sans", "sans-serif")
MONO = ("SFMono-Regular", "Menlo", "Consolas", "Liberation Mono", "monospace")


@dataclass(frozen=True, slots=True)
class Theme:
    name: str
    surface: str  # of the page behind the figure, which has no background of its own
    card: str
    line: str
    grid: str
    axis: str
    ink: str
    soft: str
    blue: str
    orange: str
    green: str
    gray: str
    amber: str
    red: str
    violet: str


LIGHT = Theme(
    name="light",
    surface="#ffffff",
    card="#f6f8fa",
    line="#d0d7de",
    grid="#e7e7e7",
    axis="#c2c2c2",
    ink="#191919",
    soft="#5f6670",
    blue="#257de0",
    orange="#f47230",
    green="#00a884",
    gray="#8c8c8c",
    amber="#d99400",
    red="#d02c2f",
    violet="#7c2fb0",
)
DARK = Theme(
    name="dark",
    surface="#0d1117",
    card="#161b22",
    line="#30363d",
    grid="#303030",
    axis="#474747",
    ink="#efefef",
    soft="#a3abb5",
    blue="#338ced",
    orange="#e76624",
    green="#00a888",
    gray="#7d7d7d",
    amber="#dfa01d",
    red="#ef5556",
    violet="#9341bd",
)
THEMES = (LIGHT, DARK)
