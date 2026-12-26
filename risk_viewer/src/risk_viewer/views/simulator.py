"""The world behind the payments: its controls, and the truth that no bank has."""

from __future__ import annotations

import pyarrow as pa
import streamlit as st

from fraud_prevention_pipeline.explanations import plain
from risk_viewer import cases, charts, shared

SPEEDS = {
    1: "Real time",
    60: "A day in 24 minutes",
    300: "A day in 5 minutes",
    1440: "A day in 1 minute",
}
INCIDENTS = {
    "testing_campaign": ("Card testing", "Bots try stolen card numbers with tiny payments."),
    "number_leak": ("Number leak", "Card numbers stolen from a shop are used, all at once."),
    "remote_access": (
        "Remote access",
        "Fraudsters control the cardholders' own phones. The model was trained without this.",
    ),
    "malformed": ("Broken messages", "A producer sends payments that break the contract."),
}
FACTS = pa.schema({"payment_id": pa.string(), "scheme": pa.string(), "amount": pa.float64()})


@shared.guarded
def render() -> None:
    shared.header(
        "Simulator", "It invents the cardholders and the fraudsters, so it knows who is who."
    )
    day = shared.simulator().status()["day"]
    clock()
    incidents()
    truth(day)


@st.fragment(run_every=shared.every())
@shared.guarded
def clock() -> None:
    service = shared.simulator()
    status = service.status()
    if status["last_error"]:
        st.error(status["last_error"][:300])
    with st.container(border=True):
        time, sent, speed, button = st.columns([2, 2, 3, 1], vertical_alignment="center")
        time.metric("Simulated time", status["simulated_time"][:16].replace("T", " "))
        sent.metric("Payments sent", f"{status['payments']:,}", help=f"{status['fraud']:,} fraud")
        choices = sorted({*SPEEDS, status["speed"]})
        chosen = speed.select_slider(
            "Speed",
            choices,
            value=status["speed"],
            format_func=lambda value: SPEEDS.get(value, f"{value:g} times real time"),
        )
        if chosen != status["speed"]:
            service.set_speed(chosen)
            st.rerun(scope="fragment")
        text, icon = (
            ("Pause", ":material/pause:")
            if status["running"]
            else ("Go on", ":material/play_arrow:")
        )
        if button.button(text, icon=icon, width="stretch"):
            service.run(not status["running"])
            st.rerun(scope="fragment")
        if status["running"] and not status["live"]:
            st.caption("The days before the live ones are being sent, as fast as they are read.")
        elif status["waiting"]:
            st.caption("The scoring is far behind. Simulated time waits until it has caught up.")


def incidents() -> None:
    st.subheader("Cause an incident", anchor=False)
    with st.container(border=True):
        kind = st.pills(
            "Incident",
            INCIDENTS,
            default="testing_campaign",
            required=True,
            format_func=lambda name: INCIDENTS[name][0],
            label_visibility="collapsed",
        )
        st.markdown(INCIDENTS[kind][1])
        size, length, button = st.columns([3, 3, 1], vertical_alignment="bottom", gap="large")
        count = size.slider("Messages" if kind == "malformed" else "Attacks", 10, 500, 60, step=10)
        minutes = length.slider("Simulated minutes", 10, 720, 60, step=10)
        if button.button("Start", type="primary", icon=":material/bolt:", width="stretch"):
            started = shared.simulator().start_incident(kind, count, minutes)
            st.toast(f"Started at {started['started_at'][11:16]} of simulated time")
        past = shared.simulator().status()["incidents"]
        if past:
            shown = [
                {
                    "Incident": INCIDENTS[one["kind"]][0],
                    "Simulated start": one["started_at"][:16].replace("T", " "),
                    "Size": one["attacks"],
                    "Minutes": one["minutes"],
                }
                for one in reversed(past)
            ]
            st.dataframe(shown, width="stretch", hide_index=True)


def truth(today: int) -> None:
    st.subheader("What the fraudsters did", anchor=False)
    service, lake = shared.simulator(), shared.scored_payments()
    if lake is None:
        return
    st.caption(
        "Their payments of one day, scored so far. No message says which ones they are, so "
        "neither the model nor the analysts can see this."
    )
    days = range(max(today - 14, 0), today + 1)
    day = st.select_slider(
        "Day", days, value=today, format_func=lambda one: _ago(today - one), key="truth-day"
    )
    fraud = [{name: row[name] for name in FACTS.names} for row in service.fraud(day)]
    rows = lake.schemes(pa.Table.from_pylist(fraud, FACTS), cases.alerts(), shared.reports())
    if not rows:
        st.info("No fraud of this day is scored yet.")
        return
    st.altair_chart(charts.schemes(rows), width="stretch")
    stories = service.schemes()
    shown = [
        {
            "Scheme": plain(row["scheme"]),
            "Amount": row["amount"],
            "Reported so far": 100 * row["reported"] / row["payments"],
            "How it works": stories[row["scheme"]],
        }
        for row in rows
    ]
    column = st.column_config
    st.dataframe(
        shown,
        width="stretch",
        hide_index=True,
        column_config={
            "Amount": column.NumberColumn(format="euro"),
            "Reported so far": column.ProgressColumn(format="%.0f%%", max_value=100),
            "How it works": column.TextColumn(width="large"),
        },
    )


def _ago(days: int) -> str:
    return {0: "today", 1: "yesterday"}.get(days, f"{days} days ago")
