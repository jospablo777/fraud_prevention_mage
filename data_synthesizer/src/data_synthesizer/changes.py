"""Changes of the simulated world, for a model that has to live through them.

A model learns how payments and fraud go together. Then people buy elsewhere, fraudsters
learn, or a shop sends broken messages. `KINDS` lists the changes that somebody can start,
in the terms of the literature.

`Levels` says how much of each kind is in force on a day. The modules that make purchases,
attacks, messages and reports read it. At level 0 they give the payments of the calm bank,
bit by bit, and at any level two runs give the same ones. Customers who have joined stay when
their change ends.

Sources of the families and the shapes:
  Gama et al. (2014), A survey on concept drift adaptation, https://doi.org/10.1145/2523813
  Lu et al. (2019), Learning under Concept Drift: A Review, https://arxiv.org/abs/2004.05785
  Lipton et al. (2018), Detecting and Correcting for Label Shift with Black Box Predictors,
      https://arxiv.org/abs/1802.03916
A comment above a kind says where such a change was seen. None of them gives its size, which is
a choice for teaching. docs/monitoring-lab.md quotes them.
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
    # 7% of the day-to-day payments were online in 2019 and 21% in 2024: European Central Bank,
    # https://www.ecb.europa.eu/stats/ecb_surveys/space/html/ecb.space2024~19d46f0f17.en.html
    Kind(
        "online_shopping",
        DATA_DRIFT,
        "Shopping moves online",
        "Cardholders buy on the internet what they used to buy in shops",
    ),
    # Prices rose by 11.5% in the European Union in the year up to October 2022: Eurostat,
    # https://ec.europa.eu/eurostat/en/web/products-euro-indicators/-/2-17112022-ap
    Kind("price_rise", DATA_DRIFT, "Prices rise", "Every purchase costs more"),
    # Cardholders purchase "differently from the rest of the year" during holidays: Dal Pozzolo
    # et al. (2018), https://doi.org/10.1109/TNNLS.2017.2736643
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
        "The bank takes over the cards of another bank and knows nothing of their past. They "
        "stay when the change ends",
    ),
    # Professional fraudsters "approximate legal forms": Phua et al. (2010),
    # https://arxiv.org/abs/1009.6119
    Kind(
        "careful_fraudsters",
        CONCEPT_DRIFT,
        "Fraudsters learn",
        "Fraudsters copy the habits of the cardholder far more often",
    ),
    # "Sometimes the criminal requests remote access": UK Finance, Annual Fraud Report 2026, p. 44,
    # https://www.ukfinance.org.uk/system/files/2026-06/UK%20Finance%20Fraud%20Report%202026.pdf
    Kind(
        "remote_access",
        CONCEPT_DRIFT,
        "A new kind of fraud",
        "Fraudsters pay through the cardholder's own phone, which no model has seen",
    ),
    # Models found in 2020 "that normal has changed": Heaven (2020), MIT Technology Review,
    # https://www.technologyreview.com/2020/05/11/1001563/covid-pandemic-broken-ai-machine-learning-amazon-retail-fraud-humans-in-the-loop/
    Kind(
        "game_credits",
        CONCEPT_DRIFT,
        "A new habit",
        "Players of a new game buy credits in small, quick payments, as only bots used to do",
    ),
    # 11% more cases of card fraud in the United Kingdom in 2025: p. 14 of the same report
    Kind(
        "fraud_wave",
        LABEL_SHIFT,
        "A wave of fraud",
        "Fraudsters attack three times as many cards in the usual ways",
    ),
    # A change of the code "pins the value of a specific int feature to -1": Breck et al. (2019),
    # https://mlsys.org/Conferences/2019/doc/2019/167.pdf
    Kind(
        "missing_devices",
        BROKEN_DATA,
        "Devices go missing",
        "A new version of the payment page forgets to send the device",
    ),
    # The type stays right and the meaning changes, which only checks of the values find:
    # Schelter et al. (2018), https://www.vldb.org/pvldb/vol11/p1781-schelter.pdf
    Kind(
        "amounts_in_cents",
        BROKEN_DATA,
        "Cents for euros",
        "Some shops send their amounts in cents",
    ),
    # Labels with "a substantial delay, a problem known as verification latency": Dal Pozzolo
    # et al. (2018), https://doi.org/10.1109/TNNLS.2017.2736643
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

    @property
    def called_off(self) -> bool:
        """Somebody ended it before its first day."""
        return self.end_day is not None and self.end_day <= self.start_day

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
