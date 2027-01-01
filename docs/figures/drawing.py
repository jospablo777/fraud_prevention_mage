"""A small set of shapes for diagrams, written as SVG without any package.

Text stays text, so it is sharp at every size and a search finds it. Lines with `flow` and
the dots of `traveller` move, unless the reader asked the system for less motion.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from html import escape
from itertools import pairwise
from math import dist
from pathlib import Path

from theme import FONTS, ICONS, MONO, Theme

type Point = tuple[float, float]

STYLE = """
.flow { stroke-dasharray: 2 10; }
.moving { display: none; }
@media (prefers-reduced-motion: no-preference) {
  .flow { animation: flow 0.8s linear infinite; }
  .moving { display: inline; }
  .still { display: none; }
}
@keyframes flow { to { stroke-dashoffset: -12; } }
"""


class Drawing:
    def __init__(self, width: int, height: int, theme: Theme, title: str) -> None:
        self.width, self.height, self.theme, self.title = width, height, theme, title
        self._parts: list[str] = []
        self._heads: set[str] = set()
        self._logos = 0

    def card(
        self,
        x: float,
        y: float,
        width: float,
        height: float,
        *,
        fill: str | None = None,
        line: str | None = None,
        dashed: bool = False,
        radius: float = 14,
    ) -> None:
        dash = ' stroke-dasharray="6 6"' if dashed else ""
        self._parts.append(
            f'<rect x="{x}" y="{y}" width="{width}" height="{height}" rx="{radius}" '
            f'fill="{fill or self.theme.card}" stroke="{line or self.theme.line}" '
            f'stroke-width="1.5"{dash}/>'
        )

    def text(
        self,
        x: float,
        y: float,
        content: str,
        *,
        size: float = 17,
        bold: bool = False,
        soft: bool = False,
        mono: bool = False,
        anchor: str = "start",
        color: str | None = None,
        halo: bool = False,
    ) -> None:
        """One line. `y` is the line under the letters. A halo hides what a card has behind it."""
        shade = color or (self.theme.soft if soft else self.theme.ink)
        family = f' font-family="{_fonts(MONO)}"' if mono else ""
        weight = ' font-weight="700"' if bold else ""
        under = (
            f' stroke="{self.theme.card}" stroke-width="6" stroke-linejoin="round" '
            'paint-order="stroke"'
            if halo
            else ""
        )
        self._parts.append(
            f'<text x="{x}" y="{y}" font-size="{size}" fill="{shade}" text-anchor="{anchor}"'
            f"{family}{weight}{under}>{escape(content)}</text>"
        )

    def lines(self, x: float, y: float, rows: Sequence[str], *, step: float = 24, **how) -> None:
        for number, row in enumerate(rows):
            self.text(x, y + number * step, row, **how)

    def symbol(self, name: str, x: float, y: float, size: float, color: str) -> None:
        """A Phosphor icon: lines in ink over a shape in `color`."""
        shapes = re.findall(r"<path [^>]*/>", (ICONS / "symbols" / f"{name}.svg").read_text())
        body = "".join(
            shape.replace('opacity="0.2"', f'fill="{color}" opacity="0.38"')
            if 'opacity="0.2"' in shape
            else shape.replace("<path ", f'<path fill="{self.theme.ink}" ', 1)
            for shape in shapes
        )
        self._parts.append(
            f'<svg x="{x}" y="{y}" width="{size}" height="{size}" viewBox="0 0 256 256">'
            f"{body}</svg>"
        )

    def logo(self, name: str, x: float, y: float, height: float) -> None:
        """A brand's own mark. A black one turns light on the dark theme."""
        path = ICONS / "logos" / f"{name}.svg"
        if not path.exists():
            path = ICONS / "logos" / f"{name}-{self.theme.name}.svg"
        source = re.sub(
            r"<!--.*?-->|<\?xml.*?\?>|<title.*?</title>", "", path.read_text(), flags=re.S
        )
        _, _, width, tall = map(float, re.search(r'viewBox="([^"]+)"', source)[1].split())
        body = source[source.index(">", source.index("<svg")) + 1 : source.rindex("</svg>")]
        self._logos += 1  # ids must differ between the logos of a drawing
        body = re.sub(r'id="([^"]+)"', rf'id="l{self._logos}-\1"', body)
        body = re.sub(r"url\(#([^)]+)\)", rf"url(#l{self._logos}-\1)", body)
        if name == "kafka":
            body = body.replace("#231f20", self.theme.ink)
        self._parts.append(
            f'<svg x="{x}" y="{y}" width="{height * width / tall:g}" height="{height}" '
            f'viewBox="0 0 {width:g} {tall:g}">{" ".join(body.split())}</svg>'
        )

    def arrow(
        self,
        *points: Point,
        color: str,
        flow: bool = True,
        dashed: bool = False,
        both: bool = False,
        width: float = 3,
    ) -> None:
        """A line with round corners. `flow` adds dots that move along it."""
        path, head = _path(points), f"url(#head-{color[1:]})"
        self._heads.add(color)
        end = f' marker-end="{head}"' + f' marker-start="{head}"' * both
        faint = ' stroke-opacity="0.35"' if flow else ""
        dash = ' stroke-dasharray="7 7"' if dashed else ""
        common = f'd="{path}" fill="none" stroke="{color}" stroke-linecap="round"'
        self._parts.append(f'<path {common} stroke-width="{width}"{faint}{dash}{end}/>')
        if flow:
            self._parts.append(f'<path {common} stroke-width="{width + 1.5}" class="flow"/>')

    def block(
        self, x: float, y: float, width: float, symbol: str, color: str, name: str, text: str
    ) -> None:
        """A step of a pipeline: its symbol, its name in the project and what it does."""
        self.card(x, y, width, 66, fill=self.theme.surface, radius=10)
        self.symbol(symbol, x + 10, y + 13, 40, color)
        self.text(x + 58, y + 28, name, size=15, mono=True)
        self.text(x + 58, y + 50, text, size=15, soft=True)

    def topic(self, x: float, y: float, width: float, name: str, color: str) -> None:
        """A Kafka topic: a pipe that lies on its side. `width` is without the open end."""
        height, bend = 38, 9
        right, middle, bottom = x + width, y + height / 2, y + height
        self._parts.append(
            f'<path d="M{x} {y} H{right} A{bend} {height / 2} 0 0 1 {right} {bottom} H{x} '
            f'A{bend} {height / 2} 0 0 1 {x} {y} Z" fill="{self.theme.card}" stroke="{color}" '
            f'stroke-width="2"/><ellipse cx="{right}" cy="{middle}" rx="{bend}" ry="{height / 2}" '
            f'fill="{color}" fill-opacity="0.22" stroke="{color}" stroke-width="2"/>'
        )
        label = x + (width - bend * 1.5) / 2
        self.text(label, middle + 5.5, name, size=15, mono=True, anchor="middle")

    def rule(self, start: Point, end: Point, *, dashed: bool = False) -> None:
        (x, y), (right, bottom) = start, end
        dash = ' stroke-dasharray="6 6"' if dashed else ""
        self._parts.append(
            f'<path d="M{x} {y} L{right} {bottom}" stroke="{self.theme.line}" '
            f'stroke-width="1.5"{dash}/>'
        )

    def bar(
        self, x: float, y: float, width: float, height: float, color: str, *, radius: float = 2
    ) -> None:
        self._parts.append(
            f'<rect x="{x:g}" y="{y:g}" width="{width:g}" height="{height:g}" rx="{radius:g}" '
            f'fill="{color}"/>'
        )

    def band(
        self, x: float, y: float, width: float, height: float, color: str, tint: float
    ) -> None:
        """A period on a time axis: a tint of its color with a strong upper edge."""
        self._parts.append(
            f'<rect x="{x:g}" y="{y:g}" width="{width:g}" height="{height:g}" fill="{color}" '
            f'fill-opacity="{tint}"/><rect x="{x:g}" y="{y:g}" width="{width:g}" height="4" '
            f'fill="{color}"/>'
        )

    def span(self, start: float, end: float, y: float, color: str) -> None:
        """A bracket that opens downwards."""
        self._parts.append(
            f'<path d="M{start:g} {y + 22:g} V{y:g} H{end:g} V{y + 22:g}" fill="none" '
            f'stroke="{color}" stroke-width="2" stroke-linejoin="round"/>'
        )

    def dot(self, x: float, y: float, radius: float, color: str) -> None:
        self._parts.append(
            f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{radius:.1f}" fill="{color}" '
            f'stroke="{self.theme.surface}" stroke-width="1"/>'
        )

    def traveller(
        self,
        way: Sequence[Point],
        *,
        seconds: float,
        start: float,
        radius: float,
        colors: tuple[str, str],
        turn: float,
    ) -> None:
        """A dot that goes along a line with round corners, again and again.

        After the share `turn` of its way it has the second color. A picture without motion
        shows it at the share `start`.
        """
        x, y = _along(way, start)
        again = f'dur="{seconds:g}s" begin="{-start * seconds:.2f}s" repeatCount="indefinite"'
        before, after = colors
        change = (
            f'<animate attributeName="fill" calcMode="discrete" values="{before};{after}" '
            f'keyTimes="0;{turn:.3f}" {again}/>'
            if before != after
            else ""
        )
        self._parts.append(
            f'<circle class="still" cx="{x:.0f}" cy="{y:.0f}" r="{radius:g}" '
            f'fill="{after if start > turn else before}"/>'
            f'<circle class="moving" r="{radius:g}" fill="{before}">'
            f'<animateMotion path="{_path(way, 40)}" {again}/>{change}'
            '<animate attributeName="opacity" values="0;1;1;0" keyTimes="0;0.06;0.94;1" '
            f"{again}/></circle>"
        )

    def curve(self, points: Sequence[Point], color: str, width: float = 3) -> None:
        path = " ".join(f"{x:.1f},{y:.1f}" for x, y in points)
        self._parts.append(
            f'<polyline points="{path}" fill="none" stroke="{color}" stroke-width="{width}" '
            'stroke-linejoin="round" stroke-linecap="round"/>'
        )

    def save(self, path: Path) -> None:
        heads = "".join(
            f'<marker id="head-{color[1:]}" viewBox="0 0 10 10" refX="7" refY="5" '
            'markerUnits="userSpaceOnUse" markerWidth="16" markerHeight="16" '
            f'orient="auto-start-reverse"><path d="M1 1 L9 5 L1 9 Z" fill="{color}" '
            f'stroke="{color}" stroke-linejoin="round"/></marker>'
            for color in sorted(self._heads)
        )
        body = "\n".join(self._parts)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {self.width} {self.height}" '
            f'font-family="{_fonts(FONTS)}" role="img" aria-labelledby="title">\n'
            f'<title id="title">{escape(self.title)}</title>\n'
            f"<style>{STYLE}</style>\n<defs>{heads}</defs>\n{body}\n</svg>\n"
        )


def _fonts(names: Sequence[str]) -> str:
    return ", ".join(f"'{name}'" if " " in name else name for name in names)


def _path(points: Sequence[Point], radius: float = 12) -> str:
    """Straight pieces that meet in quarter circles."""
    path = f"M{points[0][0]:g} {points[0][1]:g}"
    for before, corner, after in zip(points, points[1:], points[2:], strict=False):
        begin, end = (
            _toward(corner, goal, min(radius, dist(corner, goal) / 2)) for goal in (before, after)
        )
        path += f" L{begin[0]:g} {begin[1]:g} Q{corner[0]:g} {corner[1]:g} {end[0]:g} {end[1]:g}"
    return path + f" L{points[-1][0]:g} {points[-1][1]:g}"


def _along(points: Sequence[Point], share: float) -> Point:
    """The place after a share of the whole way, with sharp corners."""
    left = share * sum(dist(one, other) for one, other in pairwise(points))
    for start, goal in pairwise(points):
        length = dist(start, goal)
        if left <= length:
            return _toward(start, goal, left)
        left -= length
    return points[-1]


def _toward(start: Point, goal: Point, distance: float) -> Point:
    share = distance / dist(start, goal)
    return start[0] + (goal[0] - start[0]) * share, start[1] + (goal[1] - start[1]) * share
