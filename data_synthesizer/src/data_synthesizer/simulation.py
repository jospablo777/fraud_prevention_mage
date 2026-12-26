"""The simulated bank, one day after another.

A day depends on the seed, the day's number and the incidents, and on nothing else. The
service can stop anywhere and go on, the training code reads the same payments that the
stream carries, and a test can compute what the lake must hold.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from functools import lru_cache

import numpy as np

from data_synthesizer import reports
from data_synthesizer.attacks import CARD_TESTING, REMOTE_ACCESS, STOLEN_NUMBER, Attacks
from data_synthesizer.calibration import load
from data_synthesizer.chance import Purpose, draws
from data_synthesizer.payments import Payments
from data_synthesizer.purchases import Purchases
from data_synthesizer.reports import LONGEST_DAYS, Reports
from data_synthesizer.rhythm import day_of, day_start
from data_synthesizer.world import World

MINUTE_MS = 60_000

# At this value a model retrained on the simulated bank ranks its fraud as well as the same
# recipe ranks the real one: average precision 0.810 (mean of four banks) against 0.798.
IMITATION = 0.35

# Models train on the days before this one. The service starts its live payments here.
LIVE_DAY = 56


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


@dataclass(eq=False)
class Simulation:
    seed: int = 1
    cards: int = 20_000
    payments_per_day: float = 2.5  # of a card, on average
    imitation: float = IMITATION
    fraud_share: float | None = None  # of payments; None is the share in the real payments
    incidents: list[Incident] = field(default_factory=list)

    def __post_init__(self) -> None:
        calibration = load()
        self.world = World.build(
            self.seed, cards=self.cards, payments_per_day=self.payments_per_day
        )
        purchases = Purchases(self.world, calibration)
        share = calibration.fraud_share if self.fraud_share is None else self.fraud_share
        self.attacks = Attacks(purchases, share, self.imitation)
        self._purchases: Callable[[int], Payments] = lru_cache(3)(purchases.day)
        self._attacks: Callable[[int], Payments] = lru_cache(LONGEST_DAYS + 3)(self.attacks.day)
        self._claims: Callable[[int], Reports] = lru_cache(LONGEST_DAYS + 3)(self._told)

    @property
    def parameters(self) -> dict[str, float | None]:
        """What decides every payment, next to the incidents."""
        names = ("seed", "cards", "payments_per_day", "imitation", "fraud_share")
        return {name: getattr(self, name) for name in names}

    def payments(self, day: int) -> Payments:
        """Every payment made on a day, in time order."""
        begins = [d for d in (day - 1, day) if d >= 0]
        parts = [plan(d) for d in begins for plan in (self._purchases, self._attacks)]
        parts += [self._incident(number) for number in self._started(day - 1, day)]
        return _within(Payments.concat(parts), day)

    def reports(self, day: int) -> Reports:
        """Every fraud report made on a day, in time order."""
        first = max(0, day - LONGEST_DAYS - 1)
        parts = [self._claims(d) for d in range(first, day + 1)]
        for d in range(max(0, day - 2), day + 1):
            rng = draws(self.seed, Purpose.CLAIMS, d)
            parts.append(reports.by_mistake(self._purchases(d), rng))
        for number in self._started(first, day):
            rng = draws(self.seed, Purpose.REPORTS, number, self.incidents[number].start_ms)
            parts.append(reports.of_fraud(self._incident(number), rng))
        return _within(Reports.concat(parts), day)

    def _told(self, day: int) -> Reports:
        return reports.of_fraud(self._attacks(day), draws(self.seed, Purpose.REPORTS, day))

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
        return self.attacks.commit(rng, day, victim, scheme, shape, begins, series=number + 1)


def _within[Rows: (Payments, Reports)](rows: Rows, day: int) -> Rows:
    begin, end = day_start(day), day_start(day + 1)
    return rows[(rows.time_ms >= begin) & (rows.time_ms < end)].in_order()
