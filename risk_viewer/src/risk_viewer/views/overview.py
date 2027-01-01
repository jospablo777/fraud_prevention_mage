"""What is happening, in simulated time."""

import streamlit as st

from fraud_prevention_pipeline.explanations import plain
from risk_viewer import cases, charts, shared
from risk_viewer.lake import days_before
from risk_viewer.views.review import table_columns

PERIODS = {"Day": 1, "3 days": 3, "Week": 7, "2 weeks": 14}


def render() -> None:
    shared.header("Overview", "Every number covers a period that ends with the newest payment.")
    choice, link = st.columns([5, 1], vertical_alignment="center")
    period = choice.segmented_control(
        "Period", PERIODS, default="Day", required=True, label_visibility="collapsed"
    )
    link.link_button(
        "Start an incident",
        shared.watch("changes"),
        icon=":material/bolt:",
        width="stretch",
        help="The bank is simulated. Model watch has the controls for it.",
    )
    live(PERIODS[period])


@st.fragment(run_every=shared.every())
@shared.guarded
def live(days: int) -> None:
    lake = shared.scored_payments()
    if lake is None:
        return
    now = lake.now()
    since = days_before(now, days)
    totals, waiting = lake.summary(since), cases.open_cases()
    payments, alerts = lake.per_hour(since, now), cases.alerts_per_hour(since)

    st.badge(f"Simulated time: {shared.moment(now)}", icon=":material/schedule:", color="gray")
    tiles = st.columns(5)
    tiles[0].metric("Payments", f"{totals['payments']:,}", border=True)
    tiles[1].metric("Cards that paid", f"{totals['cards']:,}", border=True)
    tiles[2].metric(
        "Alerts of the model",
        f"{totals['alerts']:,}",
        border=True,
        help=f"Payments worth {shared.money(totals['amount_flagged'])} together",
    )
    tiles[3].metric(
        "Cases to review",
        f"{waiting['cases']:,}",
        border=True,
        help=f"With {shared.money(waiting['expected'])} of fraud expected in them",
    )
    tiles[4].metric(
        "Payment to score",
        "n/a" if totals["score_ms"] is None else f"{totals['score_ms']:,.0f} ms",
        border=True,
        help="Median time from the message in Kafka to its score, of the newest 100 payments",
    )

    left, right = st.columns(2)
    with left.container(border=True):
        st.markdown("**Payments per hour**")
        st.altair_chart(charts.payments_per_hour(payments), width="stretch")
    with right.container(border=True):
        st.markdown("**Alerts per hour**")
        st.altair_chart(charts.alerts_per_hour(alerts), width="stretch")

    places = lake.cities(since)
    left, right = st.columns([2, 3])
    with left.container(border=True):
        st.markdown("**Where the alerts are:** Europe")
        st.altair_chart(charts.alert_places(places, "europe"), width="stretch")
    with right.container(border=True):
        st.markdown("**Where the alerts are:** the world")
        st.altair_chart(charts.alert_places(places, "world"), width="stretch")

    st.subheader("Largest open cases", anchor=False)
    top = cases.queue(limit=8)
    if not top:
        st.caption("Nothing to review.")
        return
    columns = table_columns()
    st.dataframe(
        [row | {"category": plain(row["category"])} for row in top],
        width="stretch",
        hide_index=True,
        column_config=columns,
        column_order=list(columns),
    )
