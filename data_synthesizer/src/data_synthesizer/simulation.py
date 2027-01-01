"""The simulated bank, one day after another.

A day depends on the seed, the day's number, the incidents and the changes, and on nothing
else. The service can stop anywhere and go on, the training code reads the same payments
that the stream carries, and a test can compute what the lake must hold.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from copy import copy
from dataclasses import dataclass, field, replace
from functools import lru_cache, partial
from typing import Self

import numpy as np

from data_synthesizer import reports
from data_synthesizer.attacks import CARD_TESTING, REMOTE_ACCESS, STOLEN_NUMBER, Attacks
from data_synthesizer.calibration import Calibration, load
from data_synthesizer.chance import Purpose, draws
from data_synthesizer.changes import Change, Levels
from data_synthesizer.faults import as_sent
from data_synthesizer.payments import GENUINE, Payments
from data_synthesizer.purchases import Purchases
from data_synthesizer.reports import LONGEST_DAYS, Reports
from data_synthesizer.rhythm import day_of, day_start
from data_synthesizer.world import Cardholders, World

MINUTE_MS = 60_000

# At this value a model retrained on the simulated bank ranks its fraud as well as the same
# recipe ranks the real one: average precision 0.810 (mean of four banks) against 0.798.
IMITATION = 0.35

# Models train on the days before this one. The service starts its live payments here.
LIVE_DAY = 56

# The cards of another bank that joins this one, as a share of the cards here. Its
# cardholders come from a seed of their own, and its attacks have numbers of their own.
JOINING, JOINING_SEED = 0.3, 1_000_000
JOINING_ATTACKS = 1 << 40
NEVER_OPENED = 1 << 30


@dataclass(frozen=True, slots=True)
class Incident:
    """A burst of attacks that somebody starts while the simulation runs."""

    kind: str
    start_ms: int
    attacks: int  # damaged messages, if the kind is `MALFORMED`
    minutes: int


MALFORMED = "malformed"

# The scheme behind each kind of incident. Malformed messages belong to none: the outbox
# adds them.
INCIDENTS = {
    "testing_campaign": CARD_TESTING,
    "number_leak": STOLEN_NUMBER,
    "remote_access": REMOTE_ACCESS,  # a scheme that no simulated day contains
    MALFORMED: None,
}


class Population:
    """The cardholders of one bank: what they buy, what is stolen and what they report."""

    def __init__(
        self,
        world: World,
        calibration: Calibration,
        fraud_share: float,
        imitation: float,
        first_card: int = 0,
        first_attack: int = 0,
    ) -> None:
        self.seed, self.first_card = world.seed, first_card
        self.purchases = Purchases(world, calibration)
        self.attacks = Attacks(self.purchases, fraud_share, imitation)
        # The level of every change is part of the key, so a new one makes no stale day. No
        # cache refers to the population, so its memory is free as soon as nobody uses it.
        bought = partial(_numbered, self.purchases.day, first_card, first_attack)
        stolen = partial(_numbered, self.attacks.day, first_card, first_attack)
        self.bought = lru_cache(3)(bought)
        self.stolen = lru_cache(LONGEST_DAYS + 3)(stolen)
        self.told = lru_cache(LONGEST_DAYS + 3)(partial(_told, self.stolen, self.seed))

    def mistaken(self, day: int, levels: Levels) -> Reports:
        rng = draws(self.seed, Purpose.CLAIMS, day)
        return reports.by_mistake(self.bought(day, levels), rng)


def _numbered(
    plan: Callable[[int, Levels], Payments],
    first_card: int,
    first_attack: int,
    day: int,
    levels: Levels,
) -> Payments:
    payments = plan(day, levels)
    attack = np.where(payments.is_fraud, payments.attack + first_attack, GENUINE)
    return replace(payments, card=payments.card + first_card, attack=attack)


def _told(
    stolen: Callable[[int, Levels], Payments], seed: int, day: int, levels: Levels
) -> Reports:
    return reports.of_fraud(stolen(day, levels), draws(seed, Purpose.REPORTS, day), levels)


@dataclass(eq=False)
class Simulation:
    seed: int = 1
    cards: int = 20_000
    payments_per_day: float = 2.5  # of a card, on average
    imitation: float = IMITATION
    fraud_share: float | None = None  # of payments; None is the share in the real payments
    incidents: list[Incident] = field(default_factory=list)
    changes: list[Change] = field(default_factory=list)

    def __post_init__(self) -> None:
        calibration = load()
        share = calibration.fraud_share if self.fraud_share is None else self.fraud_share
        living_in = partial(
            Population, calibration=calibration, fraud_share=share, imitation=self.imitation
        )
        self.world = World.build(
            self.seed, cards=self.cards, payments_per_day=self.payments_per_day
        )
        self._bank = living_in(self.world)
        self.attacks = self._bank.attacks
        self._joined = lru_cache(4)(partial(_join, self.world, self.payments_per_day, living_in))

    @property
    def parameters(self) -> dict[str, float | None]:
        """What decides every payment, next to the incidents and the changes."""
        names = ("seed", "cards", "payments_per_day", "imitation", "fraud_share")
        return {name: getattr(self, name) for name in names}

    def altered(self, changes: Sequence[Change]) -> Self:
        """The same bank with other changes and without incidents."""
        other = copy(self)
        other.changes, other.incidents = list(changes), []
        other._joined = lru_cache(4)(self._joined.__wrapped__)
        return other

    def levels(self, day: int) -> Levels:
        """How much of each kind of change is in force."""
        return Levels.on(day, self.changes)

    def payments(self, day: int) -> Payments:
        """Every payment of a day as its message tells it, in time order."""
        return as_sent(self.made(day), self.levels(day), self.seed)

    def made(self, day: int) -> Payments:
        """The payments of a day as the cardholders and the fraudsters made them."""
        parts = [
            plan(d, self.levels(d))
            for d in (day - 1, day)
            if d >= 0
            for population in self.populations(d)
            for plan in (population.bought, population.stolen)
        ]
        parts += [self._incident(number) for number in self._started(day - 1, day)]
        return _within(Payments.concat(parts), day)

    def reports(self, day: int) -> Reports:
        """Every fraud report made on a day, in time order."""
        first = max(0, day - LONGEST_DAYS - 1)
        parts = []
        for d in range(first, day + 1):
            for population in self.populations(d):
                parts.append(population.told(d, self.levels(d)))
                if d >= day - 2:
                    parts.append(population.mistaken(d, self.levels(d)))
        for number in self._started(first, day):
            start = self.incidents[number].start_ms
            rng = draws(self.seed, Purpose.REPORTS, number, start)
            levels = self.levels(day_of(start))
            parts.append(reports.of_fraud(self._incident(number), rng, levels))
        return _within(Reports.concat(parts), day)

    def populations(self, day: int) -> list[Population]:
        """The bank's own cardholders and those who joined it.

        The number of a joining bank decides who its people are. It counts these banks by their
        first day and leaves out what was called off. So nothing that somebody plans or cancels
        gives other people to a bank that is here already.
        """
        joining = [
            change
            for change in self.changes
            if change.kind == "new_customers" and not change.called_off
        ]
        joining.sort(key=lambda change: change.start_day)
        joined = [
            self._joined(number, change)
            for number, change in enumerate(joining)
            if change.start_day <= day
        ]
        return [self._bank, *joined]

    def _started(self, first: int, last: int) -> list[int]:
        """The incidents with attacks that began in a period."""
        return [
            number
            for number, incident in enumerate(self.incidents)
            if INCIDENTS[incident.kind] is not None and first <= day_of(incident.start_ms) <= last
        ]

    def _incident(self, number: int) -> Payments:
        incident = self.incidents[number]
        kind = INCIDENTS[incident.kind]
        rng = draws(self.seed, Purpose.INCIDENTS, number, incident.start_ms)
        fits = self.attacks.tests == (kind == CARD_TESTING)
        shape = rng.choice(np.flatnonzero(fits), size=incident.attacks)
        window = incident.minutes * MINUTE_MS
        begins = incident.start_ms + rng.integers(1, window, size=incident.attacks)
        day = day_of(incident.start_ms)
        victim = rng.choice(self.world.cardholders.paying(day), size=incident.attacks)
        scheme = np.full(incident.attacks, kind)
        return self.attacks.commit(
            rng, day, victim, scheme, shape, begins, series=number + 1, levels=self.levels(day)
        )


def _join(
    bank: World,
    payments_per_day: float,
    living_in: Callable[..., Population],
    number: int,
    change: Change,
) -> Population:
    """The cardholders of another bank. Each has a first day here, as the change grows."""
    cards, seed = len(bank.cardholders), bank.seed + JOINING_SEED * (number + 1)
    count = round(cards * JOINING)
    people = Cardholders.build(seed, bank.cities, count, payments_per_day)
    days = np.arange(change.start_day, change.start_day + change.days)
    here = np.maximum.accumulate([change.level(day) for day in days.tolist()])
    opened = np.append(days, NEVER_OPENED)[
        np.searchsorted(here, np.arange(count) / count, side="right")
    ]
    world = replace(bank, seed=seed, cardholders=replace(people, opened=opened))
    return living_in(
        world, first_card=cards * (number + 1), first_attack=JOINING_ATTACKS * (number + 1)
    )


def _within[Rows: (Payments, Reports)](rows: Rows, day: int) -> Rows:
    begin, end = day_start(day), day_start(day + 1)
    return rows[(rows.time_ms >= begin) & (rows.time_ms < end)].in_order()
