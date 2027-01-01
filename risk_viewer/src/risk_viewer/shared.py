"""Connections and small helpers that every page uses."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime
from functools import wraps
from typing import Any
from urllib.parse import urlsplit

import httpx2
import psycopg
import pyarrow as pa
import streamlit as st

from fraud_prevention_pipeline.explanations import sentence
from fraud_prevention_pipeline.scorecard import current
from risk_viewer import cases, charts
from risk_viewer.lake import Lake, NoPayments
from risk_viewer.services import ScoringService
from risk_viewer.settings import settings

# Steps drawn in a waterfall. The other features share the last one.
STEPS = 8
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
    """The address of a page of Model watch, which runs on the same computer as this one."""
    host = urlsplit(st.context.url or "").hostname or "127.0.0.1"
    return f"http://{host}:{settings().watch_port}/{page}"


def every() -> str:
    """How often the live parts of a page run again."""
    return f"{settings().refresh_seconds}s"


def money(value: float | None) -> str:
    return "n/a" if value is None else f"€{value:,.2f}"


def moment(time: datetime) -> str:
    return f"{time:%a} {time.day} {time:%B %Y, %H:%M}"


def header(title: str, text: str) -> None:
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


def waterfall(evidence: Mapping[str, Any], review_cost: float) -> None:
    """The points of a payment, the strongest first, against the score that makes an alert."""
    points = evidence["points"]
    ranked = sorted(points, key=lambda name: -abs(points[name]))
    steps = [(sentence(name, evidence["values"]), points[name]) for name in ranked[:STEPS]]
    if len(ranked) > STEPS:
        rest = sum(points[name] for name in ranked[STEPS:])
        steps.append((f"{len(ranked) - STEPS} other features", rest))
    loss = evidence["values"]["amount"] + current().fraud_fee
    alert_from = review_cost / loss if loss > review_cost else None
    st.altair_chart(charts.waterfall(evidence["base"], steps, alert_from), width="stretch")
