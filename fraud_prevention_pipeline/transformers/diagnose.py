"""What is wrong, since when, and what to do about it.

An alarm asks somebody to act. An input that moved is no alarm, because people learn to ignore a
monitor that calls for nothing. Sources:
  Ewaschuk (2016), Monitoring Distributed Systems, "Every page should be actionable",
      https://sre.google/sre-book/monitoring-distributed-systems/
  Shankar et al. (2023), Moving Fast With Broken Data, on alerts that engineers silenced,
      https://arxiv.org/abs/2303.06094
"""

from collections.abc import Callable
from dataclasses import asdict, dataclass
from typing import Any

import pandas as pd

from fraud_prevention_pipeline.explanations import NAMES
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.stores import database

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

# The questions in the order in which a problem travels through the system, and the monitors
# whose limits answer each of them.
AREAS = {
    "data": ("data",),
    "inputs": ("inputs",),
    "score": ("score",),
    "fraud": ("reports",),
}
FORGOTTEN_AFTER = 3  # days without a cause. If it comes back later, it is a new one.


@dataclass(frozen=True)
class Finding:
    """`evidence` names the measurements behind it, each as monitor and subject."""

    cause: str
    area: str
    severity: str  # An `alarm` asks somebody to act, a `watch` tells what changed.
    title: str
    text: str
    advice: str
    evidence: tuple[tuple[str, str], ...]


@transformer
def diagnose(days: pd.DataFrame, facts: dict, *measures: pd.DataFrame, **kwargs) -> pd.DataFrame:
    """One row per day, with its findings and the state of each question.

    A fault in the data moves the inputs, the inputs move the scores, and the scores the
    alerts. A person needs the first of them. So broken data ends the search, and what follows
    from another finding shows as `follows` in the state of its question.
    """
    table = pd.concat(measures).set_index(["day", "monitor", "subject"]).sort_index()
    known = _causes_before(days.day.min())
    rows = []
    for day in days.day:
        today = Today(table.loc[day], facts)
        findings = [asdict(one) for one in _search(today)]
        for one in findings:
            last, since = known.get(one["cause"], (day, day))
            recent = day - last <= pd.Timedelta(days=FORGOTTEN_AFTER)
            known[one["cause"]] = (day, since if recent else day)
            one["since"] = known[one["cause"]][1].date().isoformat()
        rows.append({"day": day, "findings": findings, "states": _states(today, findings)})
    return pd.DataFrame(rows)


class Today:
    """The measurements of a day."""

    def __init__(self, table: pd.DataFrame, facts: dict) -> None:
        self.table, self.facts = table, facts

    def __call__(self, monitor: str, subject: str) -> Any:
        """The row of a measurement, with its `value`, `usual`, `low`, `high` and `detail`."""
        return self.table.loc[(monitor, subject)]

    def beyond(self, monitor: str, subject: str | None = None) -> pd.DataFrame:
        """The measurements outside their limits, the furthest first."""
        rows = self.table.loc[[monitor]].droplevel(0)
        rows = rows if subject is None else rows.loc[[subject]]
        out = rows[(rows.value < rows.low) | (rows.value > rows.high)]
        order = (out.value - out.usual).abs().sort_values(ascending=False).index
        return out.loc[order]

    @property
    def payments(self) -> int:
        return int(self("data", "payments").value)

    @property
    def alerts(self) -> str:
        """`480 alerts in place of 175`, for the payments of this day."""
        row = self("score", "alerts")
        return f"{row.detail['alerts']:,} alerts in place of {row.usual * self.payments:,.0f}"


def _search(today: Today) -> list[Finding]:
    broken = _apply(
        today,
        silent_shops,
        shops_in_cents,
        missing_payments,
        repeated_payments,
        unknown_names,
        hidden_devices,
        unusual_amounts,
    )
    if broken:
        return broken
    fraud = _apply(today, reports_missing) or _apply(today, fraud_changed, fraud_wave)
    # More fraud raises more alerts, and fraud that the scorecard misses raises fewer.
    known = {one.cause for one in fraud}
    score = _apply(today, other_policy)
    if not score:
        score += [] if "fraud_wave" in known else _apply(today, more_alerts)
        score += [] if "fraud_changed" in known else _apply(today, few_alerts)
    # The text of `more_alerts` names the features that moved.
    explained = any(one.cause == "more_alerts" for one in score)
    return [*fraud, *score, *([] if explained else _apply(today, inputs_moved))]


def _apply(today: Today, *rules: Callable[[Today], Finding | None]) -> list[Finding]:
    return [found for rule in rules if (found := rule(today))]


def _states(today: Today, findings: list[dict]) -> dict[str, str]:
    states = {}
    for area, monitors in AREAS.items():
        severities = {one["severity"] for one in findings if one["area"] == area}
        moved = any(not today.beyond(monitor).empty for monitor in monitors)
        states[area] = (
            "alarm"
            if "alarm" in severities
            else "watch"
            if severities
            else "follows"
            if moved and findings
            else "ok"
        )
    return states


def _causes_before(day: pd.Timestamp) -> dict[str, tuple[pd.Timestamp, pd.Timestamp]]:
    """The causes of the days before: when each was last seen, and since when it is there."""
    with database() as connection:
        rows = connection.execute(
            "SELECT day, findings FROM monitoring.days WHERE model_version = %s"
            " AND day < %s AND day >= %s ORDER BY day",
            [current().version, day.date(), (day - pd.Timedelta(days=FORGOTTEN_AFTER)).date()],
        ).fetchall()
    return {
        one["cause"]: (pd.Timestamp(seen), pd.Timestamp(one["since"]))
        for seen, findings in rows
        for one in findings
    }


# --- Is the data whole? ---


def silent_shops(today: Today) -> Finding | None:
    if today.beyond("data", "silent_shops").empty:
        return None
    row = today("data", "without_device")
    return Finding(
        cause="silent_shops",
        area="data",
        severity="alarm",
        title=f"{today('data', 'silent_shops').value:,.0f} online shops stopped sending the device",
        text=f"{row.value:.0%} of the online payments came without a device, {row.usual:.0%} is"
        " usual. A missing device gives points, so genuine payments look suspicious:"
        f" {today.alerts}.",
        advice="Ask the payment gateway what it changed for these shops, and have the messages"
        " completed. The scorecard needs no change.",
        evidence=(("data", "without_device"), ("data", "silent_shops"), ("points", "device_days")),
    )


def shops_in_cents(today: Today) -> Finding | None:
    if today.beyond("data", "shops_in_cents").empty:
        return None
    return Finding(
        cause="shops_in_cents",
        area="data",
        severity="alarm",
        title=f"{today('data', 'shops_in_cents').value:,.0f} shops send their amounts in cents",
        text="Their typical amount is about a hundred times the usual one. Small purchases get"
        f" the points of large ones: {today.alerts}.",
        advice="Have the payment gateway send euros again, and correct the amounts of these days"
        " before anybody trains a model with them.",
        evidence=(("data", "shops_in_cents"), ("data", "unusual_amounts"), ("inputs", "amount")),
    )


def missing_payments(today: Today) -> Finding | None:
    row = today("data", "payments")
    if today.beyond("data", "payments").empty:
        return None
    return Finding(
        cause="missing_payments",
        area="data",
        severity="alarm",
        title=f"Only {row.value:,.0f} payments arrived, {row.usual:,.0f} are usual",
        text="Either the bank had fewer payments or a part of them never reached the scorecard."
        " The chart by hour shows when the gap began.",
        advice="Compare the topic `payments` with the source. A payment that never arrived has"
        " no score, so nobody looked at it.",
        evidence=(("data", "payments"),),
    )


def repeated_payments(today: Today) -> Finding | None:
    row = today("data", "repeated_payments")
    if today.beyond("data", "repeated_payments").empty:
        return None
    return Finding(
        cause="repeated_payments",
        area="data",
        severity="alarm",
        title=f"{row.value:,.0f} payments arrived more than once",
        text="Each copy counts as a payment of its own in the features of the card, such as the"
        " number of payments in an hour.",
        advice="Find out who sends them twice. The payment_id tells the copies apart.",
        evidence=(("data", "repeated_payments"),),
    )


def unknown_names(today: Today) -> Finding | None:
    out = today.beyond("data")
    fields = {"unknown_channels": "channel", "unknown_categories": "category"}
    found = [fields[subject] for subject in out.index if subject in fields]
    if not found:
        return None
    share = max(today("data", subject).value for subject in fields)
    return Finding(
        cause="unknown_names",
        area="data",
        severity="alarm",
        title=f"New names in the field {' and '.join(found)}",
        text=f"{share:.1%} of the payments have a name that was not there when the scorecard"
        " was trained. They get the points of an unknown name, which are a guess.",
        advice="Ask the payment gateway what the names mean. A renamed value can be mapped to"
        " the old one, a new one needs a new scorecard.",
        evidence=tuple(("data", subject) for subject, field in fields.items() if field in found),
    )


def hidden_devices(today: Today) -> Finding | None:
    row = today("data", "without_device")
    if today.beyond("data", "without_device").empty or silent_shops(today):
        return None
    return Finding(
        cause="hidden_devices",
        area="data",
        severity="alarm",
        title=f"{row.value:.0%} of the online payments lack the device, {row.usual:.0%} is usual",
        text="No shop stands out, so the cause lies with the devices or with the gateway as a"
        f" whole. A missing device gives points: {today.alerts}.",
        advice="Ask the payment gateway whether browsers or apps stopped sharing the device.",
        evidence=(("data", "without_device"), ("points", "device_days")),
    )


def unusual_amounts(today: Today) -> Finding | None:
    row = today("data", "unusual_amounts")
    if today.beyond("data", "unusual_amounts").empty or shops_in_cents(today):
        return None
    return Finding(
        cause="unusual_amounts",
        area="data",
        severity="alarm",
        title=f"{row.value:.1%} of the amounts are above €{today.facts['largest_amount']:,.0f}",
        text=f"{row.usual:.1%} is usual. No shop stands out, so the unit of a single shop is not"
        f" the reason. The scorecard answers with {today.alerts}.",
        advice="Look at the largest payments of the day, and ask the payment gateway about them.",
        evidence=(("data", "unusual_amounts"), ("inputs", "amount")),
    )


# --- Does the scorecard still find the fraud? ---


def reports_missing(today: Today) -> Finding | None:
    row = today("reports", "total")
    if row.value >= row.low:
        return None
    return Finding(
        cause="reports_missing",
        area="fraud",
        severity="alarm",
        title=f"{row.detail['cards']} cards with reported fraud,"
        f" {row.detail['usual']:.0f} are usual",
        text=f"This counts the payments of the last {_days(row)} and what is usually known about"
        f" them by now. The scorecard raises {today.alerts}, so the fraud goes on and its"
        " reports are late or lost.",
        advice="Check the way from the contact center to the topic `fraud_reports`. Until the"
        " reports are back, nobody can tell how much fraud the scorecard misses. Keep these days"
        " out of any training, because their fraud looks genuine.",
        evidence=(("reports", "total"), ("score", "alerts")),
    )


def fraud_changed(today: Today) -> Finding | None:
    row = today("reports", "share")
    if row.value >= row.low:
        return None
    lost = today.beyond("fraud_points")
    lost = lost[lost.value < lost.low].head(3)
    points = _enumerate(
        [
            f"{NAMES[name].lower()} (−{one.usual - one.value:.1f})"  # noqa: RUF001
            for name, one in lost.iterrows()
        ]
    )
    lower = f" The stolen cards get fewer points than before for {points}." if points else ""
    moved = "" if len(today.beyond("inputs")) else " All payments together look as before."
    estimate = today("estimate", "recall")
    return Finding(
        cause="fraud_changed",
        area="fraud",
        severity="alarm",
        title=f"The scorecard finds {row.value:.0%} of the reported fraud,"
        f" {row.usual:.0%} is usual",
        text=f"Of {row.detail['cards']} cards with fraud in the last {_days(row)},"
        f" {row.detail['alerted']} had an alert.{lower}{moved} The estimate from the scores"
        f" alone is {estimate.value:.0%}. It assumes that a score still means the same share of"
        " fraud as before.",
        advice="Read the missed payments and look for what they share. A rule can stop them"
        " today. Train a new scorecard as soon as enough of them are reported.",
        evidence=(
            ("reports", "share"),
            *(("fraud_points", name) for name in lost.index),
            ("missed", "examples"),
            ("estimate", "recall"),
        ),
    )


def fraud_wave(today: Today) -> Finding | None:
    row = today("reports", "total")
    if row.value <= row.high:
        return None
    share = today("reports", "share")
    return Finding(
        cause="fraud_wave",
        area="fraud",
        severity="alarm",
        title=f"{row.value:.1f} times as many cards with fraud as usual",
        text=f"{row.detail['cards']} cards reported fraud on payments of the last {_days(row)},"
        f" {row.detail['usual']:.0f} are usual by now. The scorecard finds {share.value:.0%} of"
        f" it, {share.usual:.0%} is usual, and raises {today.alerts}.",
        advice="Plan more reviews. The scorecard needs no change as long as it finds its usual"
        " share. Look for a shop at which all the stolen cards paid before.",
        evidence=(("reports", "total"), ("reports", "share"), ("score", "alerts")),
    )


# --- Does the scorecard decide as before? ---


def other_policy(today: Today) -> Finding | None:
    row = today("score", "review_cost")
    if row.value == row.usual:
        return None
    return Finding(
        cause="other_policy",
        area="score",
        severity="watch",
        title=f"A review now costs €{row.value:g}, the reference has €{row.usual:g}",
        text=f"The scorecard raises an alert if the expected loss is above this cost:"
        f" {today.alerts}.",
        advice="Set a new reference if the change was intended.",
        evidence=(("score", "review_cost"), ("score", "alerts")),
    )


def more_alerts(today: Today) -> Finding | None:
    row = today("score", "alerts")
    if row.value <= row.high:
        return None
    points = today.table.loc["points"]
    grown = (points.value - points.usual).nlargest(3)
    names = _enumerate([NAMES[name].lower() for name in grown.index])
    return Finding(
        cause="more_alerts",
        area="score",
        severity="alarm",
        title=f"{today.alerts}, and no more fraud than usual",
        text="The reports of fraud are at their usual level so far, so most of the additional"
        f" alerts look false. Genuine payments get more points than before for {names}.",
        advice="Read some of the new alerts. If the payments are genuine, keep them out with a"
        " rule, and train a new scorecard that knows them.",
        evidence=(("score", "alerts"), *(("points", name) for name in grown.index)),
    )


def few_alerts(today: Today) -> Finding | None:
    row = today("score", "alerts")
    if row.value >= row.low:
        return None
    return Finding(
        cause="few_alerts",
        area="score",
        severity="alarm",
        title=today.alerts,
        text="The payments get lower scores than on the days of the reference.",
        advice="Compare the points of the features with the usual ones. A feature that stopped"
        " giving points often has a broken source.",
        evidence=(("score", "alerts"), ("score", "distribution")),
    )


# --- Do payments look as before? ---


def inputs_moved(today: Today) -> Finding | None:
    moved = today.beyond("inputs")
    if moved.empty:
        return None
    names = [NAMES[name].lower() for name in moved.index]
    more = f" and {len(names) - 2} more" if len(names) > 3 else ""
    listed = f"{', '.join(names[:2])}{more}" if more else _enumerate(names)
    first, estimate = moved.iloc[0], today("estimate", "recall")
    return Finding(
        cause="inputs_moved",
        area="inputs",
        severity="watch",
        title=f"Payments look different: {listed}",
        text=f"{first.value:.0%} of the payments moved to other values of {names[0]},"
        f" {first.usual:.1%} is usual from day to day. Going by its scores, the scorecard finds"
        f" {estimate.value:.0%} of the fraud, {estimate.usual:.0%} is usual.",
        advice="Nothing to repair as long as the scorecard finds its usual share of the fraud."
        " Look for the reason, such as a season, a campaign, new customers or a reference that"
        " is months old.",
        evidence=(*(("inputs", name) for name in moved.index[:4]), ("estimate", "recall")),
    )


def _days(row: pd.Series) -> str:
    days = row.detail["days"]
    return "day" if days == 1 else f"{days} days"


def _enumerate(names: list[str]) -> str:
    return " and ".join([", ".join(names[:-1]), names[-1]] if len(names) > 1 else names)


@test
def answers_every_question(verdicts: pd.DataFrame, *args) -> None:
    lacking = [set(AREAS) - set(states) for states in verdicts.states]
    assert not any(lacking), f"No answer for {lacking}"


@test
def starts_no_later_than_its_day(verdicts: pd.DataFrame, *args) -> None:
    wrong = [
        one["cause"]
        for day, findings in zip(verdicts.day, verdicts.findings, strict=True)
        for one in findings
        if pd.Timestamp(one["since"]) > day
    ]
    assert not wrong, f"Causes that begin after their day: {wrong}"
