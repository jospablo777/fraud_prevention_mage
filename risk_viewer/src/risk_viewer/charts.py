"""Altair charts, with one set of colors per theme.

Blue stands for payments, orange for fraud and for what points to it, green for the rule on
devices. The colors of each theme were checked against its background for contrast and
color blindness. Times are simulated and drawn as they are, in no time zone of the reader.
"""

from __future__ import annotations

import itertools
import json
from dataclasses import dataclass
from datetime import datetime
from functools import cache
from math import log
from pathlib import Path
from typing import Any

import altair as alt
import streamlit as st

from fraud_prevention_pipeline.explanations import plain

type Chart = alt.Chart | alt.LayerChart
type Rows = list[dict[str, Any]]

BANDS = ["below 0.1%", "0.1 to 1%", "1 to 10%", "10 to 50%", "50 to 90%", "above 90%"]
DETECTORS = {"model": "Model", "card_testing": "Card testing rule"}
# Center (longitude, latitude) and scale of the two maps.
VIEWS = {
    "europe": {"type": "mercator", "center": [5, 47.6], "scale": 590},
    "world": {"type": "naturalEarth1", "center": [14, 16], "scale": 132},
}
# Pixels for the labels of the two charts of a feature, so that their plots line up.
EXTENT = 34
PROBABILITIES = (0.00001, 0.0001, 0.001, 0.01, 0.1, 0.5, 0.9, 0.99, 0.999)


@dataclass(frozen=True, slots=True)
class Colors:
    payments: str
    fraud: str
    device: str
    ink: str
    muted: str
    grid: str
    quiet: str
    land: str
    surface: str


LIGHT = Colors(
    payments="#257de0",
    fraud="#f47230",
    device="#00b894",
    ink="#191919",
    muted="#666666",
    grid="#e7e7e7",
    quiet="#c9ced6",
    land="#e9edf2",
    surface="#ffffff",
)
DARK = Colors(
    payments="#338ced",
    fraud="#e76624",
    device="#00a888",
    ink="#efefef",
    muted="#9c9c9c",
    grid="#303030",
    quiet="#4a515c",
    land="#212833",
    surface="#0f1217",
)


def colors() -> Colors:
    return DARK if st.context.theme.type == "dark" else LIGHT


@cache
def _land(region: str) -> dict[str, Any]:
    return json.loads(Path(__file__).with_name("land.json").read_text())[region]


def _data(rows: Rows) -> alt.InlineData:
    """Rows for a chart. Times travel as text, which every browser shows as it is."""
    kept = [{k: v for k, v in row.items() if not isinstance(v, datetime)} for row in rows]
    return alt.InlineData(values=kept)


def _style(chart: Chart, height: int) -> Chart:
    palette = colors()
    return (
        chart.properties(height=height)
        .configure_view(strokeWidth=0)
        .configure_axis(
            gridColor=palette.grid,
            domain=False,
            ticks=False,
            labelColor=palette.muted,
            titleColor=palette.muted,
            titleFontWeight="normal",
            labelPadding=6,
            labelFlush=False,
        )
        .configure_legend(
            orient="top", title=None, labelColor=palette.muted, labelLimit=0, symbolSize=90
        )
    )


def _time(ticks: int = 6) -> dict[str, Any]:
    axis = alt.Axis(format="%a %H:%M", grid=False, tickCount=ticks, labelOverlap=True)
    return {"title": None, "axis": axis}


def payments_per_hour(rows: Rows) -> Chart:
    palette = colors()
    chart = (
        alt.Chart(_data(rows))
        .mark_area(
            line={"color": palette.payments, "strokeWidth": 2},
            color=palette.payments,
            opacity=0.12,
        )
        .encode(
            x=alt.X("time:T", **_time()),
            y=alt.Y("payments:Q", title=None, axis=alt.Axis(tickCount=3, format=",d")),
            tooltip=[
                alt.Tooltip("time:T", title="Hour from", format="%a %d %b %H:%M"),
                alt.Tooltip("payments:Q", title="Payments", format=","),
            ],
        )
    )
    return _style(chart, 200)


def alerts_per_hour(rows: Rows) -> Chart:
    palette = colors()
    named = [row | {"detector": DETECTORS[row["detector"]]} for row in rows]
    scale = alt.Scale(domain=list(DETECTORS.values()), range=[palette.fraud, palette.device])
    chart = (
        alt.Chart(_data(named))
        .mark_bar(width={"band": 0.7}, stroke=palette.surface, strokeWidth=0.5)
        .encode(
            x=alt.X("time:T", timeUnit="yearmonthdatehours", **_time()),
            y=alt.Y("alerts:Q", title=None, axis=alt.Axis(tickCount=3, format="d")),
            color=alt.Color("detector:N", scale=scale),
            tooltip=[
                alt.Tooltip("time:T", title="Hour from", format="%a %d %b %H:%M"),
                alt.Tooltip("detector:N", title="Found by"),
                alt.Tooltip("alerts:Q", title="Alerts", format=","),
            ],
        )
    )
    return _style(chart, 200)


def _map(region: str, *layers: alt.Chart, height: int) -> Chart:
    land = alt.Chart(alt.InlineData(values=_land(region))).mark_geoshape(fill=colors().land)
    return _style(alt.layer(land, *layers).project(**VIEWS[region]), height)


def alert_places(rows: Rows, region: str) -> Chart:
    """The size of a circle is the number of alerts. Cities without any are dots."""
    palette = colors()
    base = alt.Chart(_data(rows)).encode(
        longitude="longitude:Q",
        latitude="latitude:Q",
        tooltip=[
            alt.Tooltip("city:N", title="City"),
            alt.Tooltip("alerts:Q", title="Alerts", format=","),
            alt.Tooltip("payments:Q", title="Payments", format=","),
        ],
    )
    dots = base.transform_filter("datum.alerts == 0").mark_circle(
        size=14, color=palette.muted, opacity=1
    )
    circles = base.mark_circle(
        color=palette.fraud, opacity=0.72, stroke=palette.surface, strokeWidth=1
    ).encode(size=alt.Size("alerts:Q", scale=alt.Scale(range=[0, 1300], zero=True), legend=None))
    return _map(region, dots, circles, height=330)


def journey(rows: Rows, payment_id: str) -> Chart:
    """Where a card paid. A line joins each place to the next.

    Names stand at two places only, where they cannot meet: above the city with the most
    payments and below the one under review.
    """
    palette = colors()
    outside = any(not (-13 < r["longitude"] < 24 and 34 < r["latitude"] < 58) for r in rows)
    legs = [
        {
            "longitude": before["longitude"],
            "latitude": before["latitude"],
            "to_longitude": after["longitude"],
            "to_latitude": after["latitude"],
        }
        for before, after in itertools.pairwise(rows)
        if before["city"] != after["city"]
    ]
    lines = (
        alt.Chart(_data(legs))
        .mark_rule(color=palette.muted, strokeWidth=1)
        .encode(
            longitude="longitude:Q",
            latitude="latitude:Q",
            longitude2="to_longitude:Q",
            latitude2="to_latitude:Q",
        )
    )
    cities: dict[str, dict[str, Any]] = {}
    for row in rows:
        city = cities.setdefault(row["city"], row | {"payments": 0, "here": False})
        city["payments"] += 1
        city["here"] |= row["payment_id"] == payment_id
    home = max(cities.values(), key=lambda city: city["payments"])
    places = (
        alt.Chart(_data(list(cities.values())))
        .mark_circle(opacity=1, size=120, stroke=palette.surface, strokeWidth=1.5)
        .encode(
            longitude="longitude:Q",
            latitude="latitude:Q",
            color=alt.condition(
                "datum.here", alt.value(palette.fraud), alt.value(palette.payments)
            ),
            tooltip=[
                alt.Tooltip("city:N", title="City"),
                alt.Tooltip("payments:Q", title="Payments"),
            ],
        )
    )
    names = [
        alt.Chart(_data([city]))
        .mark_text(dy=shift, fontSize=12, **ink)
        .encode(longitude="longitude:Q", latitude="latitude:Q", text="city:N")
        for city, shift in ((home, -15), *((c, 17) for c in cities.values() if c["here"]))
        if shift < 0 or city is not home
        for ink in ({"stroke": palette.land, "strokeWidth": 4}, {"color": palette.ink})
    ]
    return _map("world" if outside else "europe", lines, places, *names, height=300)


def timeline(rows: Rows, payment_id: str) -> Chart:
    """The payments of a card over time. The one under review has a ring."""
    palette = colors()
    marked = [
        row
        | {
            "state": "Alert" if row["is_alert"] else "No alert",
            "this": row["payment_id"] == payment_id,
            "category": plain(row["category"]),
        }
        for row in rows
    ]
    base = alt.Chart(_data(marked)).encode(
        x=alt.X("time:T", **_time(5)),
        y=alt.Y(
            "amount:Q",
            title="Amount in euros",
            scale=alt.Scale(type="symlog", constant=1),
            axis=alt.Axis(values=[1, 10, 100, 1000, 10_000], format=",d"),
        ),
        tooltip=[
            alt.Tooltip("time:T", title="Time", format="%a %d %b %H:%M"),
            alt.Tooltip("amount:Q", title="Amount", format=",.2f"),
            alt.Tooltip("card_id:N", title="Card"),
            alt.Tooltip("category:N", title="Category"),
            alt.Tooltip("channel:N", title="Channel"),
            alt.Tooltip("city:N", title="City"),
            alt.Tooltip("fraud_probability:Q", title="Probability of fraud", format=".2%"),
        ],
    )
    dots = base.mark_circle(size=80, opacity=1, stroke=palette.surface, strokeWidth=1).encode(
        color=alt.Color(
            "state:N",
            scale=alt.Scale(domain=["No alert", "Alert"], range=[palette.payments, palette.fraud]),
        )
    )
    ring = base.transform_filter("datum.this").mark_point(
        size=260, color=palette.ink, strokeWidth=2, filled=False
    )
    return _style(dots + ring, 240)


def _logit(probability: float) -> float:
    return log(probability / (1 - probability))


def _probability_axis(low: float, high: float) -> alt.X:
    """Points on the scale, probabilities on the labels."""
    ticks = [_logit(p) for p in PROBABILITIES if low <= _logit(p) <= high]
    return alt.X(
        "start:Q",
        title="Probability of fraud",
        scale=alt.Scale(domain=[low, high], nice=False),
        axis=alt.Axis(values=ticks, labelExpr="format(1 / (1 + exp(-datum.value)), '~%')"),
    )


def waterfall(base: float, steps: list[tuple[str, float]], alert_from: float | None) -> Chart:
    """How the points of a payment add up, from the average payment to its own score.

    `alert_from` is the probability at which a payment of this amount becomes an alert.
    """
    palette, rows, at = colors(), [], base
    for text, points in steps:
        rows.append({"text": text, "start": at, "end": at + points, "points": points})
        at += points
    for row, after in itertools.pairwise(rows):
        row["next"] = after["text"]
    limit = None if alert_from is None else _logit(min(max(alert_from, 1e-9), 1 - 1e-9))
    ends = [base, at, *(row["end"] for row in rows), *([] if limit is None else [limit])]
    y = alt.Y("text:N", sort=None, title=None, axis=alt.Axis(grid=False, labelLimit=330))
    bars = (
        alt.Chart(_data(rows))
        .mark_bar(height=18, cornerRadius=2)
        .encode(
            x=_probability_axis(min(ends) - 0.9, max(ends) + 0.9),
            x2="end:Q",
            y=y,
            color=alt.condition(
                "datum.points > 0", alt.value(palette.fraud), alt.value(palette.payments)
            ),
            tooltip=[
                alt.Tooltip("text:N", title="Evidence"),
                alt.Tooltip("points:Q", title="Points", format="+.2f"),
            ],
        )
    )
    links = (
        alt.Chart(_data([row for row in rows if "next" in row]))
        .mark_rule(color=palette.muted, strokeWidth=1)
        .encode(x="end:Q", y=y, y2="next:N")
    )
    number = alt.Chart(
        _data(
            [
                # Adding zero turns -0.0 into 0.0.
                row | {"edge": max(row["start"], row["end"]), "shown": round(row["points"], 1) + 0}
                for row in rows
            ]
        )
    ).encode(x="edge:Q", y=y, text=alt.Text("shown:Q", format="+.1f"))
    text = {"align": "left", "dx": 5, "fontSize": 11}
    halo = number.mark_text(**text, stroke=palette.surface, strokeWidth=4)
    layers = [links, bars, halo, number.mark_text(**text, color=palette.ink)]
    if limit is not None:
        mark = _data([{"start": limit, "text": "alert from here"}])
        rule = alt.Chart(mark).mark_rule(color=palette.ink, strokeWidth=1.5, strokeDash=[5, 4])
        name = alt.Chart(mark).mark_text(align="left", dx=5, y=-7, color=palette.ink, fontSize=11)
        layers = [rule.encode(x="start:Q"), *layers, name.encode(x="start:Q", text="text:N")]
    return _style(alt.layer(*layers), 30 * len(rows) + 40)


def importance(rows: Rows) -> Chart:
    """Mean points of each table, over the payments the model was trained on."""
    palette = colors()
    base = alt.Chart(_data(rows)).encode(
        x=alt.X("points:Q", title="Mean points, up or down", axis=alt.Axis(tickCount=5)),
        y=alt.Y(
            "name:N",
            sort=None,
            title=None,
            scale=alt.Scale(paddingInner=0.3),
            axis=alt.Axis(grid=False, labelLimit=0),
        ),
        tooltip=[
            alt.Tooltip("name:N", title="Table"),
            alt.Tooltip("points:Q", title="Mean points", format=".2f"),
        ],
    )
    bars = base.mark_bar(color=palette.payments, cornerRadiusEnd=3)
    labels = base.mark_text(align="left", dx=5, color=palette.ink, fontSize=11).encode(
        text=alt.Text("points:Q", format=".2f")
    )
    return _style(bars + labels, 23 * len(rows) + 40)


def curve(rows: Rows, name: str, domain: tuple[float, float], symlog: bool) -> Chart:
    """The points for each value of a number, as steps between its cuts."""
    palette = colors()
    x = alt.X("value:Q", title=None, scale=_value_scale(domain, symlog), axis=_value_axis(symlog))
    line = (
        alt.Chart(_data(rows))
        .mark_line(interpolate="step-after", color=palette.payments, strokeWidth=2)
        .encode(
            x=x,
            y=alt.Y("points:Q", title="Points", axis=alt.Axis(tickCount=5, minExtent=EXTENT)),
            tooltip=[
                alt.Tooltip("value:Q", title=f"{name}, from", format=",.4~f"),
                alt.Tooltip("points:Q", title="Points", format="+.2f"),
            ],
        )
    )
    zero = (
        alt.Chart(_data([{"points": 0}]))
        .mark_rule(color=palette.muted, strokeWidth=1)
        .encode(y="points:Q")
    )
    return _style(zero + line, 250)


def spread(rows: Rows, domain: tuple[float, float], symlog: bool) -> Chart:
    """Where the payments are, under the curve of the same feature."""
    chart = (
        alt.Chart(_data(rows))
        .mark_rect(color=colors().quiet)
        .encode(
            x=alt.X(
                "start:Q", title=None, scale=_value_scale(domain, symlog), axis=_value_axis(symlog)
            ),
            x2="end:Q",
            y=alt.Y(
                "share:Q",
                title="Payments",
                axis=alt.Axis(format="~%", tickCount=2, minExtent=EXTENT),
            ),
            y2=alt.datum(0),
            tooltip=[alt.Tooltip("share:Q", title="Share of the payments", format=".1%")],
        )
    )
    return _style(chart, 90)


def _value_scale(domain: tuple[float, float], symlog: bool) -> alt.Scale:
    kind = {"type": "symlog", "constant": 1} if symlog else {}
    return alt.Scale(domain=list(domain), nice=False, **kind)


def _value_axis(symlog: bool) -> alt.Axis:
    ticks = [0, 1, 3, 10, 30, 100, 300, 1000, 3000, 10_000]
    places = {"values": ticks, "format": ",d"} if symlog else {"tickCount": 8}
    return alt.Axis(grid=False, labelOverlap=True, **places)


def categories(rows: Rows) -> Chart:
    """The points for each name, to the left and to the right of zero."""
    palette = colors()
    base = alt.Chart(_data(rows)).encode(
        x=alt.X("points:Q", title="Points", axis=alt.Axis(tickCount=5)),
        y=alt.Y("name:N", sort=None, title=None, axis=alt.Axis(grid=False)),
        tooltip=[
            alt.Tooltip("name:N", title="Value"),
            alt.Tooltip("points:Q", title="Points", format="+.2f"),
            alt.Tooltip("share:Q", title="Share of the payments", format=".1%"),
        ],
    )
    bars = base.mark_bar(height={"band": 0.6}, cornerRadiusEnd=3).encode(
        color=alt.condition(
            "datum.points > 0", alt.value(palette.fraud), alt.value(palette.payments)
        )
    )
    return _style(bars, 28 * len(rows) + 40)


def pair(rows: Rows, names: tuple[str, str]) -> Chart:
    """The points that two features give together, on top of their own."""
    palette = colors()
    limit = max(abs(row["points"]) for row in rows) or 1

    def order(side: str, most: int) -> dict[str, Any]:
        """Places in the order of their values, with at most so many labels.

        Whole pixels for each place, or the edges between small ones show as lines.
        """
        places = list(dict.fromkeys(row[side] for row in rows))
        shown = places[:: -(-len(places) // most)]
        return {
            "sort": None,
            "scale": alt.Scale(paddingInner=0.04 if len(places) < 20 else 0, round=True),
            "axis": alt.Axis(values=shown, grid=False, labelAngle=0),
        }

    chart = (
        alt.Chart(_data(rows))
        .mark_rect()
        .encode(
            x=alt.X("first:N", title=names[0], **order("first", 12)),
            y=alt.Y("second:N", title=names[1], **order("second", 16)),
            color=alt.Color(
                "points:Q",
                scale=alt.Scale(
                    domain=[-limit, 0, limit], range=[palette.payments, palette.grid, palette.fraud]
                ),
                legend=alt.Legend(title="Points", titleColor=palette.muted, orient="right"),
            ),
            tooltip=[
                alt.Tooltip("first:N", title=names[0]),
                alt.Tooltip("second:N", title=names[1]),
                alt.Tooltip("points:Q", title="Points", format="+.2f"),
            ],
        )
    )
    return _style(chart, 320)


def reliability(rows: Rows) -> Chart:
    """Predicted and reported share of fraud in each band of probability."""
    palette = colors()
    bands = [row | {"name": BANDS[row["band"]]} for row in rows]
    shares = [
        {"name": band["name"], "payments": band["payments"], "share": share, "value": band[share]}
        for band in bands
        for share in ("predicted", "reported")
    ]
    y = alt.Y("name:N", title=None, sort=BANDS, axis=alt.Axis(grid=False))
    title = "Share of the payments that are fraud"
    scale = alt.Scale(domain=["predicted", "reported"], range=[palette.payments, palette.fraud])
    dots = (
        alt.Chart(_data(shares))
        .mark_circle(size=110, opacity=1)
        .encode(
            x=alt.X("value:Q", title=title, axis=alt.Axis(format="%", tickCount=5)),
            y=y,
            color=alt.Color("share:N", scale=scale),
            tooltip=[
                alt.Tooltip("name:N", title="Predicted band"),
                alt.Tooltip("share:N", title="Value"),
                alt.Tooltip("value:Q", title="Share", format=".2%"),
                alt.Tooltip("payments:Q", title="Payments", format=","),
            ],
        )
    )
    link = (
        alt.Chart(_data(bands))
        .mark_rule(color=palette.muted, strokeWidth=1.5)
        .encode(x="predicted:Q", x2="reported:Q", y=y)
    )
    return _style(link + dots, 250)


def what_if(rows: Rows, field: str, title: str, current: float) -> Chart:
    """One outcome over the review cost, with the value in force marked."""
    palette = colors()
    count = field == "alerts_per_day"
    color = palette.payments if count else palette.fraud
    x = alt.X(
        "review_cost:Q",
        title="Review cost",
        scale=alt.Scale(type="log"),
        axis=alt.Axis(grid=False, values=[1, 3, 10, 30, 100], format="d"),
    )
    line = (
        alt.Chart(_data(rows))
        .mark_line(color=color, strokeWidth=2, point=alt.OverlayMarkDef(color=color, size=45))
        .encode(
            x=x,
            y=alt.Y(
                f"{field}:Q",
                title=None,
                axis=alt.Axis(format=",d" if count else ".0%", tickCount=4),
                scale=alt.Scale(zero=True),
            ),
            tooltip=[
                alt.Tooltip("review_cost:Q", title="Review cost", format=".1f"),
                alt.Tooltip(f"{field}:Q", title=title, format=",.0f" if count else ".1%"),
            ],
        )
    )
    rule = (
        alt.Chart(_data([{"review_cost": current}]))
        .mark_rule(color=palette.muted, strokeWidth=1.5, strokeDash=[6, 4])
        .encode(x="review_cost:Q")
    )
    return _style(rule + line, 190)


def drift(rows: Rows, limits: tuple[float, float]) -> Chart:
    """How far each feature moved since training. Lines mark the two limits."""
    palette = colors()
    base = alt.Chart(_data(rows)).encode(
        x=alt.X(
            "index:Q",
            title="Population stability index",
            scale=alt.Scale(domain=[0, max(limits[1] * 1.2, *(row["index"] for row in rows))]),
            axis=alt.Axis(tickCount=5),
        ),
        y=alt.Y("name:N", sort=None, title=None, axis=alt.Axis(grid=False, labelLimit=260)),
        tooltip=[
            alt.Tooltip("name:N", title="Feature"),
            alt.Tooltip("index:Q", title="Index", format=".3f"),
        ],
    )
    bars = base.mark_bar(height={"band": 0.6}, cornerRadiusEnd=3).encode(
        color=alt.condition(
            f"datum.index > {limits[1]}", alt.value(palette.fraud), alt.value(palette.payments)
        )
    )
    rules = (
        alt.Chart(_data([{"index": limit} for limit in limits]))
        .mark_rule(color=palette.muted, strokeWidth=1, strokeDash=[5, 4])
        .encode(x="index:Q")
    )
    return _style(bars + rules, 22 * len(rows) + 40)


def schemes(rows: Rows) -> Chart:
    """Fraudulent payments by what became of them."""
    palette = colors()
    kinds = {
        "by_model": ("Alert of the model", palette.fraud),
        "by_device_only": ("Alert of the card testing rule only", palette.device),
        "missed": ("No alert", palette.quiet),
    }
    parts = [
        {
            "scheme": plain(row["scheme"]),
            "kind": text,
            "order": order,
            "payments": row[field],
        }
        for row in rows
        for order, (field, (text, _)) in enumerate(kinds.items())
    ]
    names, shades = zip(*kinds.values(), strict=True)
    chart = (
        alt.Chart(_data(parts))
        .mark_bar(height={"band": 0.55}, stroke=palette.surface, strokeWidth=2)
        .encode(
            x=alt.X("payments:Q", title="Fraudulent payments", axis=alt.Axis(tickCount=6)),
            y=alt.Y("scheme:N", sort=None, title=None, axis=alt.Axis(grid=False)),
            color=alt.Color("kind:N", scale=alt.Scale(domain=list(names), range=list(shades))),
            order="order:Q",
            tooltip=[
                alt.Tooltip("scheme:N", title="Scheme"),
                alt.Tooltip("kind:N", title="Outcome"),
                alt.Tooltip("payments:Q", title="Payments"),
            ],
        )
    )
    return _style(chart, 36 * len(rows) + 110)
