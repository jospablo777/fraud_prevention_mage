"""What fraudsters do on a day.

Each attack replays the gaps and the amounts of one attack found in the real payments. The
data set does not say where it happened, on which device or at which shop. Those follow a
scheme, which is an assumption of this module (`SCHEMES`).

`imitation` is the chance that a fraudster copies one habit of the cardholder: the place,
the device, the shop or the hour. The higher it is, the harder the fraud is to see.

Sources of the schemes:
  UK Finance, Annual Fraud Report 2026, pages 23 to 26, on purchases with a stolen number, lost
      and stolen cards, copies of the magnetic stripe and account takeovers. Page 44 is on
      remote access,
      https://www.ukfinance.org.uk/system/files/2026-06/UK%20Finance%20Fraud%20Report%202026.pdf
  Stripe, on tiny payments that test a card,
      https://docs.stripe.com/disputes/prevention/card-testing
  Phua et al. (2010), A Comprehensive Survey of Data Mining-based Fraud Detection Research, on
      fraudsters who imitate, https://arxiv.org/abs/1009.6119
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from data_synthesizer.chance import Purpose, draws, hashed
from data_synthesizer.changes import CALM, Levels
from data_synthesizer.payments import CHIP, CONTACTLESS, NO_DEVICE, ONLINE, SWIPE, Payments
from data_synthesizer.purchases import CONTACTLESS_LIMIT_CENTS, Purchases
from data_synthesizer.rhythm import START_HOUR, day_start, fraud_rhythm, genuine_rhythm
from data_synthesizer.world import CATEGORY


@dataclass(frozen=True, slots=True)
class Scheme:
    """How a kind of fraud looks when nobody imitates the cardholder."""

    name: str
    story: str
    shops: tuple[str, ...]
    online: bool = True
    near_cardholder: bool = False
    known_shop: bool = False
    known_device: bool = False
    chances: tuple[float, float] = (0.0, 0.0)  # if all amounts are small, and if not


SCHEMES = (
    Scheme(
        "card_testing",
        "A bot tries stolen card numbers with tiny payments, then may charge one",
        ("digital_goods", "marketplace"),
    ),
    Scheme(
        "stolen_number",
        "Online purchases with a stolen number, from the fraudster's computer",
        ("marketplace", "electronics", "digital_goods", "travel", "clothing"),
        chances=(0.35, 0.45),
    ),
    Scheme(
        "account_takeover",
        "Purchases in the cardholder's account at a shop they use",
        ("marketplace", "electronics", "travel", "clothing"),
        known_shop=True,
        chances=(0.15, 0.30),
    ),
    Scheme(
        "stolen_card",
        "Contactless payments near the cardholder, below the limit that asks for a PIN",
        ("groceries", "fuel", "transport", "restaurants", "pharmacy"),
        online=False,
        near_cardholder=True,
        chances=(0.50, 0.0),
    ),
    Scheme(
        "cloned_card",
        "A copy of the magnetic stripe, swiped in another city",
        ("electronics", "clothing", "leisure"),
        online=False,
        chances=(0.0, 0.25),
    ),
    # No attack of the simulated days uses it, so no model has seen it. An incident or a change
    # starts it.
    Scheme(
        "remote_access",
        "Purchases through the cardholder's own phone, controlled from afar",
        ("digital_goods", "marketplace"),
        near_cardholder=True,
        known_device=True,
    ),
)
CARD_TESTING, STOLEN_NUMBER, ACCOUNT_TAKEOVER, STOLEN_CARD, CLONED_CARD, REMOTE_ACCESS = range(6)
HABITS = ("place", "device", "shop")

TEST_CENTS = 200  # an attack with a payment up to 2.00 is trying whether cards work
CARDS_PER_CAMPAIGN = 8  # card numbers that one bot tries in a row
CAMPAIGN_MS = 40 * 60_000
SHOP_HOURS = (8, 23)
SMALL_CENTS = CONTACTLESS_LIMIT_CENTS

GAP_SPREAD, AMOUNT_SPREAD = 0.3, 0.2  # of the logarithm, around the replayed attack

# Changes at full strength: how often careful fraudsters copy a habit, the share of the attacks
# that become the new scheme, and how many attacks a wave adds to each usual one.
CAREFUL, TAKEN_OVER, WAVE = 0.95, 0.7, 2.0

# Fraudulent payments are numbered from here, so they never meet the numbers of purchases.
FIRST_NUMBER = 1 << 32
# A day has a hundred series of attacks. The next hundred get the numbers of a day that no
# simulation reaches.
ATTACKS_PER_SERIES, SERIES_PER_DAY, FURTHER_DAYS = 100_000, 100, 10_000_000


class Attacks:
    """Fraudulent payments of any day."""

    def __init__(self, purchases: Purchases, fraud_share: float, imitation: float) -> None:
        self.purchases = purchases
        self.world = purchases.world
        self.imitation = imitation
        calibration = purchases.calibration
        self._rhythm = fraud_rhythm(calibration)
        self._usual = genuine_rhythm(calibration)

        shapes = calibration.attacks
        self.sizes = np.array([len(shape) for shape in shapes])
        self.largest = np.array([shape[:, 1].max() for shape in shapes])
        self.tests = np.array([shape[:, 1].min() <= TEST_CENTS for shape in shapes])
        self._first_step = np.cumsum(self.sizes) - self.sizes
        self._gaps, self._cents = np.concatenate(shapes).T
        # Amounts seen three times or more are prices the fraudsters chose. They stay exact.
        prices, seen = np.unique(self._cents, return_counts=True)
        self._exact = np.isin(self._cents, prices[seen >= 3])

        # Per genuine payment, so that fraud keeps its share while new cards open.
        self.per_payment = fraud_share / (1 - fraud_share) / self.sizes.mean()

    def day(self, day: int, levels: Levels = CALM) -> Payments:
        """Every payment of the attacks that start on a day, in no order."""
        rng, people = draws(self.world.seed, Purpose.ATTACKS, day), self.world.cardholders
        genuine = people.payments_per_day[people.paying(day)].sum()
        rate = self.per_payment * (1 + WAVE * levels.fraud_wave)
        shape = rng.integers(len(self.sizes), size=rng.poisson(genuine * rate))
        victim = rng.choice(people.paying(day), size=len(shape))
        begins = self._begins(rng, day, victim, self.tests[shape], self._imitation(levels))
        scheme = self._schemes(rng, shape, begins)
        if levels.remote_access:
            luck = draws(self.world.seed, Purpose.CHANGES, day, 1).random(len(scheme))
            taken = (luck < TAKEN_OVER * levels.remote_access) & (scheme != CARD_TESTING)
            scheme = np.where(taken, REMOTE_ACCESS, scheme)
        return self.commit(rng, day, victim, scheme, shape, begins, levels=levels)

    def _imitation(self, levels: Levels) -> float:
        more = max(CAREFUL - self.imitation, 0.0) * levels.careful_fraudsters
        return self.imitation + more

    def _begins(
        self,
        rng: np.random.Generator,
        day: int,
        victim: np.ndarray,
        bots: np.ndarray,
        imitation: float,
    ) -> np.ndarray:
        """When the attacks start. Together they keep the hours measured on real fraud.

        Some fraudsters wait for the hour at which the cardholder usually pays. The others
        leave room for them. Bots do not wait.
        """
        waits, rank = rng.random(len(victim)) < imitation, rng.random(len(victim))
        usual = self._usual.times(day, self.world.cardholders.usual_time[victim, 0])
        rest = self._rhythm.without(self._usual, imitation)
        others = np.where(waits, usual, rest.times(day, rank))
        return np.where(bots, self._rhythm.times(day, rank), others)

    def commit(
        self,
        rng: np.random.Generator,
        day: int,
        victim: np.ndarray,
        scheme: np.ndarray,
        shape: np.ndarray,
        begins: np.ndarray,
        series: int = 0,
        levels: Levels = CALM,
    ) -> Payments:
        """The payments of attacks on given cards, with a scheme, a shape and a start each.

        `series` tells apart several groups of attacks on one day.
        """
        world, count = self.world, len(scheme)
        further, place = divmod(series, SERIES_PER_DAY)
        numbered = (day + further * FURTHER_DAYS) * SERIES_PER_DAY + place
        first = numbered * ATTACKS_PER_SERIES
        online, near, known_shop, known_device = (
            np.array([getattr(kind, trait) for kind in SCHEMES])[scheme]
            for trait in ("online", "near_cardholder", "known_shop", "known_device")
        )
        luck = rng.random((len(HABITS), count))
        copies = dict(zip(HABITS, luck < self._imitation(levels), strict=True))
        testing = scheme == CARD_TESTING
        bot = campaigns(rng, testing)  # tests share the place, device, shop and start of one

        near |= copies["place"]
        away = rng.integers(len(world.cities), size=count)[bot]
        cardholder = self.purchases.city(day, levels.travel_season)[victim]
        city = np.where(near, cardholder, away)

        own = hashed(world.seed, Purpose.DEVICES, FIRST_NUMBER, first + bot)
        known = self.purchases.device(victim, 0, day)
        known_device |= copies["device"] & known_shop  # who took an account can fake its device
        hidden = copies["device"] & ~known_shop
        device = np.where(known_device, known, np.where(hidden, np.uint64(NO_DEVICE), own))
        device = np.where(online, device, np.uint64(NO_DEVICE))

        category = np.empty(count, dtype=np.int64)
        for number, kind in enumerate(SCHEMES):
            rows = scheme == number
            category[rows] = rng.choice([CATEGORY[name] for name in kind.shops], size=rows.sum())
        category = category[bot]
        known_shop |= copies["shop"] & ~testing & (online | near)
        favourite = world.favourite(victim, category, online, np.zeros(count, dtype=np.int64))
        place = np.where(online, len(world.cities), city)
        other = world.merchants.pick(place, category, rng.random(count)[bot])
        merchant = np.where(known_shop, favourite, other)

        begins = begins[bot] + testing * rng.integers(CAMPAIGN_MS, size=count)

        # From one row per attack to one row per payment.
        attack = np.repeat(np.arange(count), self.sizes[shape])
        start = np.cumsum(self.sizes[shape]) - self.sizes[shape]
        step = np.arange(len(attack)) - start[attack] + self._first_step[shape][attack]
        gaps = self._gaps[step] * rng.lognormal(0, GAP_SPREAD, len(step)) * 1000
        gaps[start] = 0
        passed = np.cumsum(gaps)
        varied = self._cents[step] * rng.lognormal(0, AMOUNT_SPREAD, len(step))
        cents = np.where(self._exact[step], self._cents[step], varied).round().astype(np.int64)
        tapped = scheme[attack] == STOLEN_CARD
        in_person = np.where(tapped, CONTACTLESS, np.where(copies["device"][attack], CHIP, SWIPE))
        return Payments(
            number=hashed(
                world.seed, Purpose.IDENTIFIERS, first, FIRST_NUMBER + np.arange(len(attack))
            ),
            time_ms=begins[attack] + (passed - passed[start][attack]).astype(np.int64),
            card=victim[attack],
            cents=np.where(tapped, np.minimum(cents, CONTACTLESS_LIMIT_CENTS), cents),
            merchant=merchant[attack],
            city=city[attack],
            channel=np.where(online[attack], ONLINE, in_person),
            device=device[attack],
            scheme=scheme[attack],
            attack=first + attack,
        )

    def _schemes(
        self, rng: np.random.Generator, shape: np.ndarray, begins: np.ndarray
    ) -> np.ndarray:
        """A scheme that fits the amounts of each attack. Shops are closed at night."""
        hour = ((begins - day_start(0)) // 3_600_000 + START_HOUR) % 24
        closed = (hour < SHOP_HOURS[0]) | (hour >= SHOP_HOURS[1])
        large = (self.largest[shape] > SMALL_CENTS).astype(np.int64)
        chances = np.array([kind.chances for kind in SCHEMES])[:, large]
        chances *= ~(closed & ~np.array([[kind.online] for kind in SCHEMES]))
        edges = np.cumsum(chances, axis=0) / chances.sum(axis=0)
        picked = (rng.random(len(shape)) > edges).sum(axis=0)
        return np.where(self.tests[shape], CARD_TESTING, picked)


def campaigns(rng: np.random.Generator, testing: np.ndarray) -> np.ndarray:
    """Per attack, the one that stands for its campaign, or itself if it is not a test."""
    leader = np.arange(len(testing))
    tests = np.flatnonzero(testing)
    if len(tests):
        number = rng.integers(max(1, round(len(tests) / CARDS_PER_CAMPAIGN)), size=len(tests))
        _, first, group = np.unique(number, return_index=True, return_inverse=True)
        leader[tests] = tests[first[group]]
    return leader
