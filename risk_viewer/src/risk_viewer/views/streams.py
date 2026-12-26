"""State of the five streams and the size of the table they fill."""

import streamlit as st

from risk_viewer import shared

STORIES = {
    "score_payments": "Compares each payment with the past of its card, scores it, explains it",
    "detect_card_testing": "Finds devices that pay with many cards within an hour",
    "archive_scores": "Writes every scored payment to the Delta table",
    "store_alerts": "Copies the alerts of both detectors to PostgreSQL",
    "store_reports": "Copies the cardholders' reports to PostgreSQL",
}


def render() -> None:
    shared.header("Streams", "Five pipelines of one MageML service. Each message counts once.")
    live()


@st.fragment(run_every=shared.every())
@shared.guarded
def live() -> None:
    streams = {stream["pipeline"]: stream for stream in shared.scoring_service().streams()}
    for name in sorted(streams, key=lambda one: list(STORIES).index(one) if one in STORIES else 9):
        stream = streams[name]
        with st.container(border=True):
            text, *numbers = st.columns([7, 3, 3, 2, 2], vertical_alignment="center")
            running = stream["state"] == "running"
            badge = (
                ":green-badge[:material/check: running]"
                if running
                else f":red-badge[:material/error: {stream['state']}]"
            )
            text.markdown(f"**{name}** {badge}  \n{STORIES.get(name, '')}")
            if stream["last_error"] and not running:
                text.caption(stream["last_error"][:300])
            slowest = max((b["p95_ms"] for b in stream["blocks"] if b["p95_ms"]), default=None)
            numbers[0].metric("Read", f"{stream['messages_in']:,}")
            numbers[1].metric("Written", f"{stream['messages_out']:,}")
            numbers[2].metric("Waiting", f"{sum(stream['lag'].values()):,}")
            numbers[3].metric(
                "Slowest block",
                f"{slowest:.1f} ms" if slowest else "none",
                help="95th percentile of the time a batch takes in it",
            )
    if shared.lake().ready:
        size = shared.lake().storage()
        st.caption(
            f"Delta table of scored payments: {size['bytes'] / 1e6:,.1f} MB in "
            f"{size['files']:,} files"
        )
