"""Cases for the analysts, those with a high risk first."""

from __future__ import annotations

from datetime import timedelta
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
    status = filters[1].segmented_control("Status", ["Open", "All"], default="Open", required=True)
    detector = filters[2].segmented_control("Found by", DETECTORS, default="Any", required=True)
    order = filters[3].selectbox("Sort by", ORDERS)

    queue = cases.queue(
        only_open=status == "Open", detector=DETECTORS[detector], order=ORDERS[order]
    )
    if not queue:
        st.info("No cases match.")
        return
    columns = table_columns() | ({} if status == "Open" else {"state": "State"})
    st.html(panels.levels(shared.fraud_by_level(), charts.colors()))
    picked = case_table(
        [row | {"state": state(row)} for row in queue],
        columns,
        height=320,
        on_select="rerun",
        selection_mode="single-row",
        key="queue",
    )
    if len(queue) == cases.LONGEST_QUEUE:
        st.caption(f"The first {len(queue)} cases. Others move up as these are decided.")
    rows = picked.selection.rows
    case(queue[rows[0] if rows and rows[0] < len(queue) else 0], analyst.strip())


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
    note = st.text_input("Note", key=f"note-{payment['payment_id']}")
    fraud, genuine = st.columns(2)
    missing = not analyst
    decision = None
    if fraud.button("Fraud", type="primary", icon=":material/block:", disabled=missing):
        decision = "fraud"
    if genuine.button("Genuine", icon=":material/check:", disabled=missing):
        decision = "genuine"
    if missing:
        st.caption("Enter your name above to decide.")
    if decision:
        cases.decide(payment["payment_id"], decision, analyst, note)
        st.toast(f"Saved as {decision}")
        st.rerun()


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
