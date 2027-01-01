"""Cases for the analysts, those with a high risk first."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta
from functools import partial
from typing import Any

import pandas as pd
import streamlit as st

from fraud_prevention_pipeline import risk
from fraud_prevention_pipeline.explanations import plain
from risk_viewer import cases, charts, panels, shared

DETECTORS = {"Any": "", "Model": "model", "Card testing rule": "card_testing"}
ORDERS = {
    "Risk level, then loss": "level",
    "Highest risk": "risk",
    "Largest expected loss": "loss",
    "Newest": "newest",
}
HISTORY = 40
CHOSEN = "case"  # in the session: the id of the payment that the page shows
# PostgreSQL can have an alert before the Delta table has its payment, and keeps it for longer.
NOT_STORED = (
    "The table does not hold these payments. New ones arrive within seconds, and old ones are "
    "deleted after some weeks."
)


def table_columns() -> dict[str, Any]:
    """The columns of a list of cases, and how each looks."""
    column = st.column_config
    return {
        "event_time": column.DatetimeColumn("Time", format="ddd D MMM, HH:mm", timezone="UTC"),
        "amount": column.NumberColumn("Amount", format="euro"),
        "fraud_probability": column.NumberColumn("Probability of fraud"),
        "expected_loss": column.NumberColumn("Expected loss", format="euro"),
        "reasons": column.TextColumn("Why", width="large"),
        "category": "Shop sells",
        "channel": "Channel",
        "city": "City",
        "card_id": "Card",
    }


def case_table(rows: list[dict[str, Any]], columns: dict[str, Any], **options: Any) -> Any:
    """Cases, with each probability in the color of its level and the name of the level."""
    palette = charts.colors()

    def paint(probability: float) -> str:
        return f"background-color: {palette.tint(risk.level(probability), panels.CELL)}"

    def words(probability: float) -> str:
        return f"{panels.percent(probability)} {risk.level(probability).name}"

    named = [row | {"category": plain(row["category"])} for row in rows]
    table = pd.DataFrame(named, columns=list(columns)).style
    table = table.map(paint, subset=["fraud_probability"]).format({"fraud_probability": words})
    return st.dataframe(table, width="stretch", hide_index=True, column_config=columns, **options)


@shared.guarded
def render() -> None:
    shared.header(
        "Review queue",
        "Red cases come first, then amber, then green. Inside a color, the largest expected loss "
        "comes first: the probability of fraud times what the payment would cost.",
    )
    filters = st.columns([2, 1.4, 2.6, 2], vertical_alignment="bottom")
    analyst = filters[0].text_input(
        "Your name", key="analyst", placeholder="Recorded with each decision"
    )
    status = filters[1].segmented_control(
        "Status", ["Open", "All"], default="Open", required=True, on_change=choose
    )
    detector = filters[2].segmented_control(
        "Found by", DETECTORS, default="Any", required=True, on_change=choose
    )
    order = filters[3].selectbox("Sort by", ORDERS, on_change=choose)

    queue = cases.queue(
        only_open=status == "Open", detector=DETECTORS[detector], order=ORDERS[order]
    )
    if not queue:
        st.info("No cases match.")
        return
    # New alerts move the rows while somebody works on a case. So the page remembers the payment
    # and marks its row each time. A case that has left the list makes room for the first.
    listed = [row["payment_id"] for row in queue]
    remembered = st.session_state.get(CHOSEN)
    place = listed.index(remembered) if remembered in listed else 0
    st.session_state[CHOSEN] = listed[place]
    st.session_state.queue = {"selection": {"rows": [place], "columns": [], "cells": []}}
    columns = table_columns() | ({} if status == "Open" else {"state": "State"})
    st.html(panels.levels(shared.fraud_by_level(), charts.colors()))
    case_table(
        [row | {"state": state(row)} for row in queue],
        columns,
        height=320,
        on_select=partial(choose, listed),
        selection_mode="single-row",
        key="queue",
    )
    if len(queue) == cases.LONGEST_QUEUE:
        st.caption(f"The first {len(queue)} cases. Others move up as these are decided.")
    case(queue[place], analyst.strip())


def choose(listed: Sequence[str] = ()) -> None:
    """Remember the payment of the marked row, or none after a change of the list.

    Streamlit calls it before it draws the page again, so `listed` is what the analyst saw.
    """
    rows = st.session_state.queue["selection"]["rows"] if listed else []
    st.session_state[CHOSEN] = listed[rows[0]] if rows else None


def state(payment: dict[str, Any]) -> str:
    """What became of a case."""
    if payment["decision"]:
        return f"{payment['decision']}, says {payment['analyst']}"
    if payment["reported_at"]:
        return "reported by the cardholder"
    return "open" if payment["is_open"] else "closed after a week"


def case(payment: dict[str, Any], analyst: str) -> None:
    """One payment with its evidence, its card, its device and the two decisions."""
    with st.container(border=True):
        shared.probability(payment["fraud_probability"], payment["expected_loss"])
        facts, evidence = st.columns([2, 5], gap="large")
        with facts:
            describe(payment)
            decide(payment, analyst)
            st.link_button(
                "Open in the Case desk",
                shared.desk(payment["payment_id"]),
                icon=":material/open_in_new:",
                help="Similar cases, a second model, what would change the score, and more",
            )
        with evidence:
            why, card, device = st.tabs(["Why", "The card", "The device"])
            with why:
                reasons(payment)
            with card:
                card_history(payment)
            with device:
                device_history(payment)


def describe(payment: dict[str, Any]) -> None:
    st.subheader(shared.money(payment["amount"]), anchor=False)
    st.markdown(
        f"{payment['merchant_id']}, {plain(payment['category'])}  \n"
        f"{payment['channel']} payment in {payment['city']}, {payment['country']}  \n"
        f"{shared.moment(payment['event_time'])}  \n"
        f"{payment['card_id']}"
    )


def decide(payment: dict[str, Any], analyst: str) -> None:
    if payment["decision"]:
        st.success(f"Marked {payment['decision']} by {payment['analyst']}")
    elif payment["reported_at"]:
        st.info(f"The cardholder reported it on {shared.moment(payment['reported_at'])}")
    payment_id = payment["payment_id"]
    st.text_input("Note", key=f"note-{payment_id}")
    for column, decision, look in zip(
        st.columns(2),
        ("fraud", "genuine"),
        ({"type": "primary", "icon": ":material/block:"}, {"icon": ":material/check:"}),
        strict=True,
    ):
        column.button(
            decision.capitalize(),
            disabled=not analyst,
            on_click=save,
            args=(payment_id, decision),
            **look,
        )
    if not analyst:
        st.caption("Enter your name above to decide.")


@shared.guarded
def save(payment_id: str, decision: str) -> None:
    """Store a decision about the payment that was on the screen at the click.

    The page may show another one after that, because new alerts come in all the time.
    """
    analyst = st.session_state.analyst.strip()
    if analyst:
        cases.decide(payment_id, decision, analyst, st.session_state[f"note-{payment_id}"])
        st.toast(f"Saved as {decision}")


def reasons(payment: dict[str, Any]) -> None:
    """The model's evidence. The rule stores none of the model's, so it is computed again."""
    rule = payment["evidence"].get("card_testing")
    if rule:
        st.warning(
            f"Card testing: this device paid {rule['payments']} times with {rule['cards']} cards "
            "within an hour.",
            icon=":material/smart_toy:",
        )
    evidence = payment["evidence"].get("model")
    if evidence is None and shared.lake().ready:
        stored = shared.lake().payment(payment["payment_id"], payment["event_time"])
        evidence = None if stored is None else shared.explain(stored)
    if evidence is None:
        return
    shared.reasons(
        evidence,
        payment["fraud_probability"],
        shared.review_cost(),
        "The page How it decides computes what another value would change.",
    )


def history(field: str, payment: dict[str, Any]) -> list[dict[str, Any]]:
    """The payments of the same card or device, up to a day after this one."""
    if not shared.lake().ready:
        return []
    until = payment["event_time"] + timedelta(days=1)
    return shared.lake().history(field, payment[field], until, HISTORY)


def card_history(payment: dict[str, Any]) -> None:
    rows = history("card_id", payment)
    if not rows:
        st.info(NOT_STORED)
        return
    st.caption(f"The last {len(rows)} payments of the card. A ring marks the one under review.")
    st.altair_chart(charts.timeline(rows, payment["payment_id"]), width="stretch")
    st.altair_chart(charts.journey(rows, payment["payment_id"]), width="stretch")


def device_history(payment: dict[str, Any]) -> None:
    if payment["device_id"] is None:
        st.caption(
            "The device hid its identity."
            if payment["channel"] == "online"
            else "No device: the card was used in person."
        )
        return
    rows = history("device_id", payment)
    if not rows:
        st.info(NOT_STORED)
        return
    if len(rows) == 1:
        st.caption(f"Device {payment['device_id']} made no other payment.")
        return
    cards = len({row["card_id"] for row in rows})
    st.caption(
        f"The last {len(rows)} payments of device {payment['device_id']}, with "
        f"{cards} card{'s' * (cards > 1)}. A ring marks the one under review."
    )
    st.altair_chart(charts.timeline(rows, payment["payment_id"]), width="stretch")
    column = st.column_config
    shown = {
        "event_time": column.DatetimeColumn("Time", format="ddd D MMM, HH:mm:ss", timezone="UTC"),
        "card_id": "Card",
        "amount": column.NumberColumn("Amount", format="euro"),
        "merchant_id": "Shop",
        "category": "Shop sells",
        "city": "City",
    }
    st.dataframe(
        [row | {"category": plain(row["category"])} for row in reversed(rows)],
        width="stretch",
        hide_index=True,
        column_config=shown,
        column_order=list(shown),
    )
