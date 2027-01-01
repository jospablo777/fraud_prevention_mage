"""The days of the bank that wait for a verdict."""

import pandas as pd

from fraud_prevention_pipeline.monitoring import known_until
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import DAY_STARTS_AT, database, lake, query

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@data_loader
def days_to_judge(*args, **kwargs) -> pd.DataFrame:
    """Days that are over and have no verdict, or one that knew of fewer payments or reports.

    `reports` counts all reports up to the end of the day. A verdict uses no later ones, so it
    is the same for a day that was judged at once and for one that waited for a week. The
    oldest days come first. `days_per_run` and `payments_per_run` bound the memory of a run,
    and the next one goes on. A day with more payments than that comes alone.
    """
    nothing = pd.DataFrame(
        {"day": pd.Series(dtype="datetime64[us]"), "payments": [], "reports": []}
    )
    version = {"version": current().version}
    with database() as connection:
        [exists] = connection.execute("SELECT to_regclass('monitoring.reference')").fetchone()
        reference = (
            exists
            and connection.execute(
                "SELECT first_day FROM monitoring.reference WHERE model_version = %(version)s",
                version,
            ).fetchone()
        )
        if not reference:
            return nothing
        payments = lake()
        days = payments.sql("FROM full_days() ORDER BY day").df()
        over = known_until(payments, connection).tz_localize(None)
        judged = query(
            connection,
            "SELECT day, payments, reports FROM monitoring.days WHERE model_version = %(version)s",
            version,
        )
        told = query(
            connection,
            "SELECT (reported_at - make_interval(hours => %(starts)s))::date AS day, count(*) AS n"
            " FROM fraud_reports GROUP BY 1 ORDER BY 1",
            {"starts": DAY_STARTS_AT},
        )
    known = told.n.cumsum().to_numpy()
    place = pd.to_datetime(told.day).searchsorted(days.day, side="right")
    days["reports"] = [int(known[one - 1]) if one else 0 for one in place]
    ends = days.day + pd.Timedelta(hours=24 + DAY_STARTS_AT)
    days = days[(days.day >= pd.Timestamp(reference[0])) & (ends <= over)]
    judged["day"] = pd.to_datetime(judged.day)
    both = days.merge(judged, on="day", how="left", suffixes=("", "_then"))
    new = (both.payments != both.payments_then) | (both.reports != both.reports_then)
    waiting = days[new.to_numpy()].head(int(kwargs["days_per_run"]))
    fits = waiting.payments.cumsum() <= int(kwargs["payments_per_run"])
    return waiting.head(max(1, int(fits.sum()))).reset_index(drop=True)


@test
def comes_in_order(days: pd.DataFrame, *args) -> None:
    assert days.day.is_monotonic_increasing, "An older day comes after a newer one"
