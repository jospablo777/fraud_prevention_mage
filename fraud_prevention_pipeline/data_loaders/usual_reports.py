"""How much fraud the bank has usually heard of, so many days after the payment."""

import pandas as pd

from fraud_prevention_pipeline.monitoring import database, lake, query

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

LONGEST = 28  # days after the payment
FEWEST_DAYS = 3  # behind each number


@data_loader
def usual_reports(days: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """Cards with reported fraud per payment, by the age of the payment at the end of a day.

    `alerted` counts the cards for which the scorecard raised an alert, `missed` the others.
    A card counts once a day, because a cardholder reports all payments of a theft together.
    All days before the end of the reference take part, for as long as they were followed.
    """
    last = days.day.max().date()
    with database() as connection:
        reports = query(
            connection,
            "SELECT payment_id, reported_at FROM fraud_reports",
            {},
        )
    payments = lake()
    payments.register("reports", reports)
    return payments.execute(
        """
        WITH counted AS (SELECT * FROM full_days() WHERE day <= $last),
        cards AS (
            SELECT p.day, p.card_id, bool_or(p.is_alert) AS alerted,
                bank_day(min(r.reported_at)) AS told_on
            FROM payments((SELECT min(day) FROM counted), $last) AS p
            JOIN reports AS r USING (payment_id)
            GROUP BY ALL
        ),
        followed AS (
            SELECT age, sum(payments) AS payments, count(*) AS days
            FROM range($longest) AS ages(age)
            JOIN counted ON counted.day + age::INTEGER <= $last
            GROUP BY age
        )
        SELECT followed.age::INTEGER AS age,
            count(*) FILTER (alerted) / any_value(followed.payments) AS alerted,
            count(*) FILTER (NOT alerted) / any_value(followed.payments) AS missed
        FROM followed
        LEFT JOIN cards ON cards.day + age::INTEGER <= $last
            AND cards.told_on <= cards.day + age::INTEGER
        WHERE followed.days >= $fewest
        GROUP BY age
        ORDER BY age
        """,
        {"last": last, "longest": LONGEST, "fewest": FEWEST_DAYS},
    ).df()


@test
def starts_on_the_day_of_the_payment(usual: pd.DataFrame, *args) -> None:
    assert usual.age.tolist() == list(range(len(usual))), f"Ages {usual.age.tolist()}"


@test
def expects_some_reports_on_the_first_day(usual: pd.DataFrame, *args) -> None:
    first = usual.iloc[0]
    assert first.alerted > 0, "No fraud with an alert is known at the end of its day"
    assert first.missed > 0, "No fraud without an alert is known at the end of its day"
