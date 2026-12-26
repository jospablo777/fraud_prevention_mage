"""Entry point of the dashboard: page setup and navigation.

Streamlit runs a file in a folder named `pages` as a script of its own until this one has run
once, and the first visitor of a deep link gets an empty page. Hence `views`.
"""

import streamlit as st

from risk_viewer.views import health, overview, review, scorecard, simulator, streams

st.set_page_config(page_title="Fraud prevention", page_icon=":material/shield:", layout="wide")
# The default leaves 96 pixels empty above each title.
st.html("<style>.stMainBlockContainer {padding-top: 4rem}</style>")

PAGES = (
    (overview, "Overview", ":material/monitoring:"),
    (review, "Review queue", ":material/inbox:"),
    (scorecard, "How it decides", ":material/balance:"),
    (health, "Model health", ":material/ecg_heart:"),
    (simulator, "Simulator", ":material/theater_comedy:"),
    (streams, "Streams", ":material/stream:"),
)
st.navigation(
    [
        st.Page(
            page.render,
            title=title,
            icon=icon,
            url_path=page.__name__.rsplit(".", 1)[-1],
            default=page is overview,
        )
        for page, title, icon in PAGES
    ],
    position="top",
).run()
