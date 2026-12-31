"""Changes of the simulated world, for a model that has to live through them.

A model learns how payments and fraud go together. Then people buy elsewhere, fraudsters
learn, or a shop sends broken messages. `KINDS` lists the changes that somebody can start,
in the terms of the literature. docs/monitoring-lab.md names the sources.

`Levels` says how much of each kind is in force on a day. The modules that make purchases,
attacks, messages and reports read it. At level 0 they give the payments of the calm bank,
bit by bit, and at any level two runs give the same ones.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, fields
from typing import Literal, Self

DATA_DRIFT = "data drift"
CONCEPT_DRIFT = "concept drift"
LABEL_SHIFT = "label shift"
BROKEN_DATA = "broken data"
LABEL_TROUBLE = "label trouble"

FAMILIES = {
    DATA_DRIFT: "Payments look different. Two that look the same are fraud as often as before",
    CONCEPT_DRIFT: "Payments that look the same are fraud more or less often than before",
    LABEL_SHIFT: "There is more fraud, of the kinds that the model knows",
    BROKEN_DATA: "The payments are as before, and their messages are wrong",
    LABEL_TROUBLE: "The fraud is as before, and the bank hears of it later or never",
}


@dataclass(frozen=True, slots=True)
class Kind:
    name: str
    family: str
    title: str
    story: str


KINDS = (
    Kind(
        "online_shopping",
        DATA_DRIFT,
        "Shopping moves online",
        "Cardholders buy on the internet what they used to buy in shops",
    ),
    Kind("price_rise", DATA_DRIFT, "Prices rise", "Every purchase costs more"),
    Kind(
        "travel_season",
        DATA_DRIFT,
        "The holidays begin",
        "Three times as many cardholders travel abroad",
    ),
    Kind(
        "new_customers",
        DATA_DRIFT,
        "New customers arrive",
        "The bank takes over the cards of another bank and knows nothing of their past",
    ),
    Kind(
        "careful_fraudsters",
        CONCEPT_DRIFT,
        "Fraudsters learn",
        "Fraudsters copy the habits of the cardholder far more often",
    ),
    Kind(
        "remote_access",
        CONCEPT_DRIFT,
        "A new kind of fraud",
        "Fraudsters pay through the cardholder's own phone, which no model has seen",
    ),
    Kind(
        "game_credits",
        CONCEPT_DRIFT,
        "A new habit",
        "Players of a new game buy credits in small, quick payments, as only bots used to do",
    ),
    Kind(
        "fraud_wave",
        LABEL_SHIFT,
        "A wave of fraud",
        "Fraudsters attack three times as many cards in the usual ways",
    ),
    Kind(
        "missing_devices",
        BROKEN_DATA,
        "Devices go missing",
        "A new version of the payment page forgets to send the device",
    ),
    Kind(
        "amounts_in_cents",
        BROKEN_DATA,
        "Cents for euros",
        "Some shops send their amounts in cents",
    ),
    Kind(
        "slow_reports",
        LABEL_TROUBLE,
        "Reports pile up",
        "The bank records what cardholders report about ten days later",
    ),
    Kind(
        "lost_reports",
        LABEL_TROUBLE,
        "Reports get lost",
        "Most reports of fraud never reach the records of the bank",
    ),
)

type Shape = Literal["sudden", "gradual", "temporary", "recurring"]


@dataclass(frozen=True, slots=True)
class Change:
    kind: str
    start_day: int
    strength: float = 1.0  # share of the full effect, which the modules define
    shape: Shape = "sudden"
    days: int = 14  # that a gradual change grows, and that the last two shapes stay
    end_day: int | None = None  # the first day without it, if somebody repaired it
    hidden: bool = False  # the lab asks its visitor to find it

    def level(self, day: int) -> float:
        """How much of the change is in force on a day, from 0 to its strength."""
        passed = day - self.start_day
        if passed < 0 or (self.end_day is not None and day >= self.end_day):
            return 0.0
        match self.shape:
            case "gradual":
                return self.strength * min(1.0, (passed + 1) / self.days)
            case "temporary":
                return self.strength * (passed < self.days)
            case "recurring":
                return self.strength * (passed // self.days % 2 == 0)
        return self.strength


@dataclass(frozen=True, slots=True)
class Levels:
    """The level of each kind on one day. Two changes of a kind count as the stronger one."""

    online_shopping: float = 0.0
    price_rise: float = 0.0
    travel_season: float = 0.0
    new_customers: float = 0.0
    careful_fraudsters: float = 0.0
    remote_access: float = 0.0
    game_credits: float = 0.0
    fraud_wave: float = 0.0
    missing_devices: float = 0.0
    amounts_in_cents: float = 0.0
    slow_reports: float = 0.0
    lost_reports: float = 0.0

    @classmethod
    def on(cls, day: int, changes: Iterable[Change]) -> Self:
        levels = dict.fromkeys((field.name for field in fields(cls)), 0.0)
        for change in changes:
            levels[change.kind] = max(levels[change.kind], change.level(day))
        return cls(**levels)


CALM = Levels()
NAMES = tuple(kind.name for kind in KINDS)
