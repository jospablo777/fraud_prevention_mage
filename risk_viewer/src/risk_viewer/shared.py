"""Connections and small helpers that every page uses."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime
from functools import wraps
from math import log
from typing import Any
from urllib.parse import urlsplit

import httpx2
import psycopg
import pyarrow as pa
import streamlit as st

from fraud_prevention_pipeline import risk
from fraud_prevention_pipeline.explanations import sentence
from fraud_prevention_pipeline.scorecard import current
from risk_viewer import cases, charts, panels
from risk_viewer.lake import Lake, NoPayments, days_before
from risk_viewer.services import ScoringService
from risk_viewer.settings import settings

# Features with a bar of their own. The others share the last one. The strongest ones of both
# directions are among them, because an analyst needs the evidence for the cardholder too.
BARS, OF_EACH_SIDE = 10, 2
# Most reports of fraud arrive within a week. The payments of the three weeks before it say what
# a probability was worth, if there are enough of them.
SETTLED, MEASURED, ENOUGH = 7, 21, 30
CLOSEST = 100
# Alerts keep three decimals of each point. A larger difference comes from another scorecard.
ROUNDING = 0.02
# A probability that is stored as 0 or 1 is a rounded one, and both have no logarithm of odds.
SMALLEST = 1e-9
NO_PAYMENTS = "No scored payments yet. The first ones arrive a few seconds after the start."


@st.cache_resource
def lake() -> Lake:
    return Lake(settings().lake_root)


@st.cache_resource
def scoring_service() -> ScoringService:
    return ScoringService(settings().scoring_url, settings().scoring_token)


@st.cache_data(ttl="30s", show_spinner=False)
def reports() -> pa.Table:
    return cases.reports()


def guarded[**P](show: Callable[P, None]) -> Callable[P, None]:
    """Puts a message in the place of this part of a page while a server or the data is away.

    A part with `run_every` comes back by itself, the others with the next click.
    """

    @wraps(show)
    def shown(*args: P.args, **kwargs: P.kwargs) -> None:
        try:
            show(*args, **kwargs)
        except NoPayments:
            st.info(NO_PAYMENTS)
        except psycopg.OperationalError:
            st.error("PostgreSQL did not answer. New alerts wait in Kafka until it does.")
        except httpx2.HTTPError as error:
            st.error(f"The {error.request.url.host} service did not answer: {error}")

    return shown


def watch(page: str = "") -> str:
    """The address of a page of Model watch."""
    return _beside(settings().watch_port, page)


def desk(payment_id: str) -> str:
    """The address of a case in the Case desk."""
    return _beside(settings().desk_port, f"?case={payment_id}")


def _beside(port: int, page: str) -> str:
    """The other web apps run on the same computer as this one."""
    host = urlsplit(st.context.url or "").hostname or "127.0.0.1"
    return f"http://{host}:{port}/{page}"


def every() -> str:
    """How often the live parts of a page run again."""
    return f"{settings().refresh_seconds}s"


def money(value: float | None) -> str:
    return "n/a" if value is None else f"€{value:,.2f}"


def moment(time: datetime) -> str:
    return f"{time:%a} {time.day} {time:%B %Y, %H:%M}"


def header(title: str, text: str) -> None:
    st.html(panels.styles())
    st.title(title, anchor=False)
    st.caption(text)


def scored_payments() -> Lake | None:
    """The table, or None with a word to the reader while it does not exist."""
    if lake().ready:
        return lake()
    st.info(NO_PAYMENTS)
    return None


@st.cache_data(ttl="5s", show_spinner=False)
def review_cost() -> float:
    """The limit in force: the value broadcast to the stream, or the scorecard's own."""
    try:
        live = scoring_service().review_cost()
    except httpx2.HTTPError:
        live = None
    return current().review_cost if live is None else live


def explain(payment: Mapping[str, Any]) -> dict[str, Any]:
    """The evidence for a payment's score, as `model_alerts` attaches it to an alert."""
    card = current()
    [points] = card.by_feature(card.points([payment]))
    return {
        "base": card.base,
        "points": dict(zip(card.features, points.tolist(), strict=True)),
        "values": {name: payment[name] for name in card.features},
    }


def settled() -> tuple[datetime, datetime] | None:
    """Begin and end of the weeks whose reports have arrived. None before the first payment."""
    try:
        until = days_before(lake().now(), SETTLED)
    except NoPayments:
        return None
    return days_before(until, MEASURED), until


@st.cache_data(ttl="5m", show_spinner=False)
def fraud_by_level() -> dict[str, float]:
    """The share of the payments of each level that was reported as fraud."""
    weeks = settled()
    if weeks is None:
        return {}
    bands = lake().reliability(reports(), *weeks, [level.start for level in risk.LEVELS[1:]])
    return {
        risk.LEVELS[band["band"]].name: band["reported"]
        for band in bands
        if band["payments"] >= ENOUGH
    }


@st.cache_data(ttl="5m", show_spinner=False)
def closest(probability: float) -> dict[str, int]:
    """What became of the payments with the closest probability, or nothing while they lack."""
    weeks = settled()
    if weeks is None:
        return {}
    found = lake().closest(reports(), probability, *weeks, CLOSEST)
    return found if found["payments"] == CLOSEST else {}


def probability(value: float, loss: float) -> None:
    """The probability of fraud of a payment, in the color of its level."""
    st.html(panels.probability(value, money(loss), closest(value), charts.colors()))


def reasons(
    evidence: Mapping[str, Any], probability: float, review_cost: float, otherwise: str
) -> None:
    """What raised and what lowered the probability, and from where on there is an alert.

    `otherwise` says where to see what another value would change. In an experiment, 91% of the
    people read bars like these as a forecast of that, which they are not (Collaris et al. 2026,
    https://doi.org/10.1177/14738716261434842).
    """
    base = evidence["base"]
    inside = min(max(probability, SMALLEST), 1 - SMALLEST)
    gap = log(inside / (1 - inside)) - base - sum(evidence["points"].values())
    if abs(gap) < ROUNDING:
        base += gap
    points = risk.percentage_points(base, evidence["points"])
    ordered = sorted(points, key=lambda name: -points[name])
    strongest = sorted(points, key=lambda name: -abs(points[name]))
    first = [*ordered[:OF_EACH_SIDE], *ordered[-OF_EACH_SIDE:], *strongest]
    shown = set(list(dict.fromkeys(first))[:BARS])
    rows = [(sentence(name, evidence["values"]), points[name]) for name in ordered if name in shown]
    rest = [points[name] for name in ordered if name not in shown]
    start = float(risk.chance(base))
    st.html(panels.reasons(rows, rest, start, charts.colors()))
    st.caption(f"The bars describe this payment as it is. {otherwise}")
    cost = evidence["values"]["amount"] + current().fraud_fee
    if cost > review_cost:
        st.caption(
            f"A payment of this amount raises an alert from {review_cost / cost:.2%}. Its "
            f"expected loss is then higher than the {money(review_cost)} that a review costs."
        )
