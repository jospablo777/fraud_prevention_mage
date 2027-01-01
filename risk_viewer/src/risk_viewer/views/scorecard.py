"""How the model decides: its tables, and a payment to try them on."""

import streamlit as st

from fraud_prevention_pipeline.explanations import NAMES, plain
from fraud_prevention_pipeline.features import CATEGORIES, CHANNELS
from fraud_prevention_pipeline.scorecard import current
from risk_viewer import charts, playground, shared, tables


def render() -> None:
    shared.header(
        "How it decides",
        "The model is a scorecard. It reads points for each feature from a table and adds them "
        "up, so the parts of the sum are the explanation.",
    )
    attempt, curves, pairs, weight = st.tabs(
        ["Try a payment", "One feature", "Two features", "What counts most"]
    )
    with attempt:
        try_payment()
    with curves:
        one_feature()
    with pairs:
        two_features()
    with weight:
        st.caption(
            "Mean distance of a table's points from zero, over the payments of the training days."
        )
        st.altair_chart(charts.importance(tables.importance()), width="stretch")


def try_payment() -> None:
    st.caption(
        "A cardholder from Ghent paid here and there for two weeks. Now somebody pays with the "
        "card. The features and the score come from the code that the stream runs."
    )
    fields = ("amount", "category", "channel", "shop", "device", "city", "hour", "times")
    state = st.session_state
    if "try-amount" not in state:
        _fill("Lunch as usual")
    st.pills(
        "Scenario",
        playground.SCENARIOS,
        default="Lunch as usual",
        key="scenario",
        on_change=lambda: _fill(state.scenario),
    )
    choices, result = st.columns([2, 5], gap="large")
    with choices:
        st.number_input("Amount in euros", 0.0, 20_000.0, step=10.0, key="try-amount")
        left, right = st.columns(2)
        left.selectbox("Shop sells", CATEGORIES, format_func=plain, key="try-category")
        right.selectbox("Channel", CHANNELS, key="try-channel")
        left.selectbox("Shop", ["usual", "new"], key="try-shop")
        right.selectbox(
            "Device",
            ["own", "new", "hidden"],
            key="try-device",
            disabled=state["try-channel"] != "online",
            help="Only online payments have one",
        )
        left.selectbox("City", playground.PLACES, key="try-city")
        right.slider("Hour", 0, 23, key="try-hour")
        st.slider(
            "Payments like this one, four minutes apart", 1, 12, key="try-times", help="Bots repeat"
        )
    attempt = playground.Attempt(**{field: state[f"try-{field}"] for field in fields})
    features = playground.features_of(attempt)
    evidence = shared.explain(features)
    card, limit = current(), shared.review_cost()
    probability = float(card.probability(card.points([features]))[0])
    loss = probability * (attempt.amount + card.fraud_fee)
    with result:
        shared.probability(probability, loss)
        cost = shared.money(limit)
        if loss > limit:
            text = f"Alert: the expected loss is higher than the {cost} of a review"
            st.badge(text, icon=":material/notifications_active:", color="blue")
        else:
            text = f"No alert: a review costs {cost}, more than the expected loss"
            st.badge(text, icon=":material/notifications_off:", color="gray")
        shared.reasons(
            evidence, probability, limit, "Change a value on the left to see what it would do."
        )
        with st.expander("The features of the last payment"):
            shown = [
                {"Feature": NAMES[name], "Value": "none" if value is None else str(value)}
                for name, value in features.items()
            ]
            st.dataframe(shown, width="stretch", hide_index=True)


def _fill(scenario: str | None) -> None:
    """Set every field of the form to a scenario."""
    attempt = playground.SCENARIOS[scenario or "Lunch as usual"]
    for field in playground.Attempt.__slots__:
        st.session_state[f"try-{field}"] = getattr(attempt, field)


def one_feature() -> None:
    st.caption(
        "One point multiplies the odds of fraud by 2.7, and two points by 7.4. Minus one point "
        "divides them by 2.7."
    )
    feature = st.selectbox("Feature", current().features, format_func=NAMES.get, index=10)
    term = tables.single(feature)
    if "names" in term["axes"][0]:
        st.altair_chart(charts.categories(tables.named(feature)), width="stretch")
        return
    curve, spread = tables.steps(feature)
    domain, wide = (curve[0]["value"], curve[-1]["value"]), feature in tables.WIDE
    st.altair_chart(charts.curve(curve, NAMES[feature], domain, wide), width="stretch")
    st.altair_chart(charts.spread(spread, domain, wide), width="stretch")
    missing = tables.shares_of(feature)[0]
    if missing:
        st.caption(
            f"{missing:.0%} of the payments have no value here. They get "
            f"{term['points'][0]:+.2f} points."
        )


def two_features() -> None:
    st.caption("Some values say more together. These points come on top of those of each feature.")
    found = tables.pairs()
    chosen = st.selectbox("Pair", found, format_func=tables.name_of)
    names = (NAMES[chosen[0]], NAMES[chosen[1]])
    st.altair_chart(charts.pair(tables.grid(found[chosen]), names), width="stretch")
