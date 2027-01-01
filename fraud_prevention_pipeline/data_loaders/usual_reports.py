"""How much fraud the bank has usually heard of, so many days after the payment."""

import pandas as pd

from fraud_prevention_pipeline.stores import database, lake, query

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
    Each day of the reference takes part for as long as it was followed, and `cards` is the
    number of cards behind both values.

    No other day counts, even if the lake has more. It loses them at some point, and a verdict
    must not depend on when. After an empty start the scorecard also finds less while the
    profiles of the cards fill: 54% of the reported cards in the first week, 64% in the second
    and 69% from the third on (mean of 38 simulated banks).
    """
    first, last = days.day.min().date(), days.day.max().date()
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
        WITH counted AS (SELECT * FROM full_days() WHERE day BETWEEN $first AND $last),
        cards AS (
            SELECT p.day, p.card_id, bool_or(p.is_alert) AS alerted,
                bank_day(min(r.reported_at)) AS told_on
            FROM scored($first, $last) AS p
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
            count(*) FILTER (NOT alerted) / any_value(followed.payments) AS missed,
            count(card_id) AS cards
        FROM followed
        LEFT JOIN cards ON cards.day + age::INTEGER <= $last
            AND cards.told_on <= cards.day + age::INTEGER
        WHERE followed.days >= $fewest
        GROUP BY age
        ORDER BY age
        """,
        {"first": first, "last": last, "longest": LONGEST, "fewest": FEWEST_DAYS},
    ).df()


@test
def starts_on_the_day_of_the_payment(usual: pd.DataFrame, *args) -> None:
    assert usual.age.tolist() == list(range(len(usual))), f"Ages {usual.age.tolist()}"
