"""How the model does against reported fraud, and the limit that decides on alerts."""

import streamlit as st

from risk_viewer import cases, charts, shared, tables
from risk_viewer.lake import days_before

# Limits compared in the charts under "Review cost".
CHOICES = (0.5, 1.0, 2.0, 3.0, 5.0, 8.0, 12.0, 20.0, 35.0, 60.0, 100.0)
# How long the reports have had to arrive, and the days that are measured before that.
SETTLE = {"1 day": 1, "3 days": 3, "1 week": 7}
WINDOW = 7


def render() -> None:
    shared.header(
        "Model health", "What cardholders reported so far is all that a bank knows about fraud."
    )
    verdict()
    if shared.scored_payments() is None:
        return
    outcomes, limit = st.tabs(["Outcomes", "Review cost"])
    with outcomes:
        settle = st.segmented_control(
            "One week of payments, up to",
            SETTLE,
            default="1 week",
            required=True,
            format_func=lambda age: f"{age} ago",
            help="Reports arrive late: 70% within a day of the payment, 76% within three days "
            "and 88% within a week.",
        )
        performance(SETTLE[settle])
    with limit:
        review_cost()


@st.fragment(run_every="30s")
@shared.guarded
def verdict() -> None:
    """The main finding of the monitoring service. Model watch shows what is behind it."""
    said, link = st.columns([5, 1], vertical_alignment="center")
    link.link_button("Model watch", shared.watch(), icon=":material/open_in_new:", width="stretch")
    last = cases.verdict()
    if last is None:
        said.info("The monitoring has not judged a day yet.", icon=":material/hourglass_empty:")
        return
    day = f"{last['day']:%A} {last['day'].day} {last['day']:%B}"
    if not last["findings"]:
        said.success(f"{day}: the scorecard does as well as in its test.", icon=":material/check:")
        return
    main = last["findings"][0]
    show = said.error if main["severity"] == "alarm" else said.warning
    show(f"**{day}: {main['title']}.** {main['text']}", icon=":material/monitor_heart:")


@st.fragment(run_every="30s")
@shared.guarded
def performance(settle: int) -> None:
    lake, reports = shared.lake(), shared.reports()
    tested = tables.content()["tested_on"]["against_reports"][str(settle)]
    until = days_before(lake.now(), settle)
    since = days_before(until, WINDOW)
    result = lake.outcomes(reports, since, until)
    if not result["fraud"]:
        st.info("No reported fraud is that old yet. Choose fewer days, or wait.")
        return
    recall = result["caught"] / result["fraud"]
    precision = result["caught"] / max(result["alerts"], 1)
    tiles = st.columns(4)
    tiles[0].metric(
        "Recall",
        f"{recall:.1%}",
        against_usual(recall, tested["recall"]),
        delta_color="off",
        border=True,
        help=f"Reported fraud that had an alert: {result['caught']} of {result['fraud']}",
    )
    tiles[1].metric(
        "Precision",
        f"{precision:.1%}",
        against_usual(precision, tested["precision"]),
        delta_color="off",
        border=True,
        help=f"Alerts that were reported as fraud: {result['caught']} of {result['alerts']}",
    )
    lost = result["amount_missed"] / max(result["amount_caught"] + result["amount_missed"], 0.01)
    tiles[2].metric(
        "Fraud with an alert",
        shared.money(result["amount_caught"]),
        f"{1 - lost:.0%} of the euros",
        delta_color="off",
        delta_arrow="off",
        border=True,
    )
    tiles[3].metric(
        "Fraud without one",
        shared.money(result["amount_missed"]),
        f"{lost:.0%} of the euros",
        delta_color="off",
        delta_arrow="off",
        border=True,
    )
    with st.container(border=True):
        st.markdown("**Reliability:** predicted against reported fraud, by band of probability")
        bands = lake.reliability(reports, since, until)
        st.altair_chart(charts.reliability(bands), width="stretch")


def against_usual(measured: float, expected: float) -> str:
    """The usual share was measured in the same way: a week, and the reports known by then."""
    return f"{(measured - expected) * 100:+.1f} points against the usual share"


@shared.guarded
def review_cost() -> None:
    st.markdown(
        "A payment raises an alert when its expected loss is higher than the cost of a review. "
        "A higher cost gives fewer alerts. A change applies to the next batch of payments."
    )
    service, lake = shared.scoring_service(), shared.lake()
    history, active = service.review_cost_history(), shared.review_cost()

    until = days_before(lake.now(), SETTLE["1 week"])
    effect = lake.what_if(shared.reports(), CHOICES, days_before(until, WINDOW), until)
    if effect:
        st.caption(
            "The payments of the week before the last one, had each limit been in force. The "
            "dashed line is the current one."
        )
        columns = st.columns(3)
        for column, field, title in (
            (columns[0], "alerts_per_day", "Alerts per day"),
            (columns[1], "recall", "Recall"),
            (columns[2], "precision", "Precision"),
        ):
            with column.container(border=True):
                st.markdown(f"**{title}**")
                st.altair_chart(charts.what_if(effect, field, title, active), width="stretch")

    with st.form("review-cost", border=True):
        fields = st.columns([1, 1, 2], vertical_alignment="bottom")
        value = fields[0].number_input(
            "Review cost in euros", 0.1, 1000.0, active, step=0.5, format="%.1f"
        )
        author = fields[1].text_input("Your name")
        reason = fields[2].text_input("Reason")
        if st.form_submit_button("Apply", type="primary"):
            if author.strip() and reason.strip():
                service.set_review_cost(value, author.strip(), reason.strip())
                shared.review_cost.clear()
                st.rerun()
            st.warning("A change needs a name and a reason.")
    if history:
        st.dataframe(
            [
                {
                    "Changed (UTC)": change["at"][:16].replace("T", " "),
                    "Review cost": change["value"],
                    "By": change["by"],
                    "Reason": change["reason"],
                }
                for change in history
            ],
            width="stretch",
            hide_index=True,
            column_config={"Review cost": st.column_config.NumberColumn(format="€%.2f")},
        )
