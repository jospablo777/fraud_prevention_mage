"""What the scorecard found and missed, by week and by country."""

import pandas as pd

from fraud_prevention_pipeline.explanations import THEME
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import database, lake, query

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def weekly_results(days: pd.DataFrame, *args, **kwargs) -> dict:
    """Counts of alerts and of fraud with and without one.

    A week ends with the newest full day or 7, 14 or 21 days before it. Alerts count as open
    for a week, unless somebody told the bank earlier. `themes` says for how many alerts each
    theme was the strongest reason.
    """
    last = days.day.max()
    with database() as connection:
        told = query(
            connection,
            """
            SELECT payment_id, true AS is_fraud, true AS is_told FROM fraud_reports
            UNION ALL
            (
                SELECT DISTINCT ON (payment_id) payment_id, decision = 'fraud', true
                FROM reviews
                WHERE payment_id NOT IN (SELECT payment_id FROM fraud_reports)
                ORDER BY payment_id, decided_at DESC, review_id DESC
            )
            """,
            {},
        )
    payments = lake()
    payments.register("told", told)
    values = {"first": days.day.min().date(), "last": last.date()}
    source = """
        SELECT *, coalesce(is_fraud, false) AS fraud, coalesce(is_told, false) AS known,
            ($last::DATE - day) // 7 AS weeks_ago
        FROM payments($first, $last)
        LEFT JOIN told USING (payment_id)
    """
    counts = """
        count(*) AS payments,
        count(*) FILTER (is_alert) AS alerts,
        count(*) FILTER (is_alert AND fraud) AS found,
        count(*) FILTER (is_alert AND NOT known AND weeks_ago = 0) AS open,
        count(*) FILTER (NOT is_alert AND fraud) AS missed,
        coalesce(sum(amount) FILTER (is_alert AND fraud), 0) AS amount_found,
        coalesce(sum(amount) FILTER (NOT is_alert AND fraud), 0) AS amount_missed
    """
    weeks = payments.execute(
        f"SELECT weeks_ago, min(day) AS first_day, max(day) AS last_day, {counts}"
        f" FROM ({source}) GROUP BY weeks_ago HAVING count(DISTINCT day) = 7"
        " ORDER BY weeks_ago DESC",
        values,
    ).df()
    countries = payments.execute(
        f"SELECT country, {counts} FROM ({source}) GROUP BY country"
        " ORDER BY found + missed DESC, country",
        values,
    ).df()
    alerts = payments.execute(
        f"SELECT weeks_ago, {', '.join(FEATURES)} FROM ({source}) WHERE is_alert", values
    ).df()
    themes = _themes(alerts)
    return {
        "results": {
            "weeks": [
                _plain(week) | {"themes": themes.get(week["weeks_ago"], {})}
                for week in weeks.to_dict("records")
            ],
            "countries": [_plain(one) for one in countries.to_dict("records")],
        }
    }


def _themes(alerts: pd.DataFrame) -> dict[int, dict[str, int]]:
    card = current()
    points = card.by_feature(card.points({name: alerts[name].to_numpy() for name in FEATURES}))
    strongest = pd.DataFrame(points, columns=list(FEATURES)).T.groupby(THEME).sum().T.idxmax(axis=1)
    return {
        week: rows.value_counts().to_dict() for week, rows in strongest.groupby(alerts.weeks_ago)
    }


def _plain(row: dict) -> dict:
    return {
        name: f"{value.date()}"
        if isinstance(value, pd.Timestamp)
        else round(value, 2)
        if isinstance(value, float)
        else value
        for name, value in row.items()
        if name != "weeks_ago"
    }


@test
def counts_every_alert_by_its_theme(found: dict, *args) -> None:
    for week in found["results"]["weeks"]:
        counted = sum(week["themes"].values())
        assert counted == week["alerts"], f"{counted} of {week['alerts']} from {week['first_day']}"
