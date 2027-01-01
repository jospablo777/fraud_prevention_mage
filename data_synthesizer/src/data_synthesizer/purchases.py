"""What cardholders buy on a day.

A cardholder goes out, or online, a few times a day around their usual hours. On each
occasion they pay one to four times, minutes apart, mostly at shops they know. The amounts
follow the measured distribution: a payment's level (category, cardholder, shop and noise)
is ranked among all levels, and the amount is read off the real amounts at that rank.
"""

from __future__ import annotations

import numpy as np

from data_synthesizer.calibration import Calibration
from data_synthesizer.chance import Purpose, draws, fixed, hashed
from data_synthesizer.changes import CALM, Levels
from data_synthesizer.payments import CHIP, CONTACTLESS, GENUINE, NO_DEVICE, SWIPE, Payments
from data_synthesizer.payments import ONLINE as ONLINE_CHANNEL
from data_synthesizer.rhythm import START_HOUR, day_start, genuine_rhythm
from data_synthesizer.world import CATEGORIES, CATEGORY, World

# Chances of one, two, three and four payments on an occasion, and the pause between them.
STEP_CHANCES = np.array([0.6, 0.25, 0.1, 0.05])
STEPS_PER_OCCASION = float(STEP_CHANCES @ np.arange(1, 5))
PAUSE_MINUTES = 9.0

USUAL_TIME_SPREAD = 0.1  # of a day's payments
DAY_TRIPS = 0.03  # share of days in another city of the country
# Banks may accept a contactless payment without a PIN up to 50 euros: Commission Delegated
# Regulation (EU) 2018/389, article 11, https://eur-lex.europa.eu/eli/reg_del/2018/389/oj
CONTACTLESS_LIMIT_CENTS = 5_000
CONTACTLESS_SHARE = 0.85
SWIPE_SHARE_HOME, SWIPE_SHARE_ABROAD = 0.01, 0.1

UNKNOWN_DEVICE = 0.08  # share of online payments without a device id
BORROWED_DEVICE = 0.005
DEVICE_LIFE_DAYS = 900
WRONG_CITY = 0.01  # share of online payments whose network address points to another city

# How much each part moves the level of an amount, in standard deviations of the noise.
CARDHOLDER_EFFECT, SHOP_EFFECT, NOISE = 0.45, 0.35, 0.8

# Days no simulation reaches. They give the levels that all other days are ranked against.
REFERENCE_DAYS = range(100_000, 100_004)

# Changes at full strength: the share of the visits to shops that move online, how much
# prices rise, and the share of the cardholders who play the new game on a day.
MOVED_ONLINE, DEARER, PLAYERS = 0.5, 0.4, 0.03
CREDITS = range(3, 11)  # payments of a player in a row
CREDIT_CENTS, CREDIT_CHANCES = (99, 199, 499), (0.6, 0.3, 0.1)
CREDIT_PAUSE_MINUTES = 3.0
GAME_SHOPS = 3


class Purchases:
    """Genuine payments of any day."""

    def __init__(self, world: World, calibration: Calibration) -> None:
        self.world = world
        self.calibration = calibration
        self._rhythm = genuine_rhythm(calibration)
        # Later payments of an occasion blur a burst, so the first ones carry a larger one.
        self._deviation = calibration.burst_deviation * STEPS_PER_OCCASION
        levels = [self._plan(day)[1] for day in REFERENCE_DAYS]
        self._levels = np.quantile(np.concatenate(levels), np.linspace(0, 1, 2001))

    def day(self, day: int, levels: Levels = CALM) -> Payments:
        """Every purchase that starts on a day, in no order. A few end after midnight."""
        payments, level = self._plan(day, levels)
        rank = np.interp(level, self._levels, np.linspace(0, 1, len(self._levels)))
        amounts = self.calibration.amounts_cents
        cents = amounts[(rank * (len(amounts) - 1)).round().astype(np.int64)]
        cents = np.round(cents * (1 + DEARER * levels.price_rise)).astype(np.int64)
        bought = self._pay(payments, cents, day)
        if not levels.game_credits:
            return bought
        return Payments.concat([bought, self._credits(day, levels.game_credits)])

    def device(self, card: np.ndarray, number: np.ndarray | int, day: int) -> np.ndarray:
        """Identity of the cardholder's first or second device. Each is replaced after 900 days."""
        seed = self.world.seed
        owner = np.where(number == 0, self.world.cardholders.phone[card], card)
        age = fixed(seed, Purpose.DEVICES, owner, number) * DEVICE_LIFE_DAYS
        generation = ((day + age) // DEVICE_LIFE_DAYS).astype(np.int64)
        return hashed(seed, Purpose.DEVICES, owner, number, generation)

    def city(self, day: int, season: float = 0.0) -> np.ndarray:
        """Where each cardholder is on a day."""
        cities, home = self.world.cities, self.world.cardholders.home
        visits = fixed(self.world.seed, Purpose.TRIPS, np.arange(len(home)), day) < DAY_TRIPS
        abroad = self.world.trip(day, season)
        return np.where(abroad >= 0, abroad, np.where(visits, cities.neighbour[home], home))

    def usual_hours(self, card: int) -> list[float]:
        """The two hours of the day around which a card pays."""
        times = self._rhythm.times(0, self.world.cardholders.usual_time[card]) - day_start(0)
        return sorted(((times / 3_600_000 + START_HOUR) % 24).tolist())

    def _plan(self, day: int, levels: Levels = CALM) -> tuple[Payments, np.ndarray]:
        """Who pays, when and where, and the level of each amount."""
        world, people = self.world, self.world.cardholders
        rng = draws(world.seed, Purpose.PURCHASES, day)

        occasions = rng.poisson(people.payments_per_day / STEPS_PER_OCCASION)
        # Every card pays on the reference days, also one that opens late or never. So the
        # amounts stay the same if a change of the bank ends before all its cards are open.
        if day not in REFERENCE_DAYS:
            occasions[people.opened > day] = 0
        who = np.repeat(np.arange(len(people)), occasions)
        usual = people.usual_time[who, rng.integers(0, 2, len(who))]
        rank = (usual + USUAL_TIME_SPREAD * rng.standard_normal(len(who))) % 1
        rhythm = self._rhythm.with_bursts(
            world.seed, day, self._deviation, self.calibration.burst_memory_seconds
        )
        begins = rhythm.times(day, rank)
        steps = 1 + rng.choice(len(STEP_CHANCES), size=len(who), p=STEP_CHANCES)

        occasion = np.repeat(np.arange(len(who)), steps)
        first = np.cumsum(steps) - steps
        pause = rng.exponential(PAUSE_MINUTES * 60_000, len(occasion))
        pause[first] = 0
        passed = np.cumsum(pause)
        time = begins[occasion] + (passed - passed[first][occasion]).astype(np.int64)

        card = who[occasion]
        share = people.online_share[who]
        share = share + (1 - share) * MOVED_ONLINE * levels.online_shopping
        online = (rng.random(len(who)) < share)[occasion]
        side = online.astype(np.int64)
        taste = people.tastes[card, side]
        category = np.minimum(
            (rng.random(len(card))[:, None] > taste).sum(axis=1), len(CATEGORIES) - 1
        )

        city = self.city(day, levels.travel_season)[card]
        at_home = city == people.home[card]
        choice = (rng.random(len(card)) < 0.3).astype(np.int64)
        favourite = world.favourite(card, category, online, choice)
        anywhere = world.merchants.pick(
            np.where(online, len(world.cities), city), category, rng.random(len(card))
        )
        loyal = (rng.random(len(card)) < people.loyalty[card]) & (online | at_home)
        merchant = np.where(loyal, favourite, anywhere)

        proxy = people.proxy[card]
        hidden = online & (proxy >= 0) & (rng.random(len(card)) < 0.5)
        misplaced = online & (rng.random(len(card)) < WRONG_CITY)
        shown = np.where(hidden, proxy, np.where(misplaced, world.cities.neighbour[city], city))

        level = (
            np.array([row[3] for row in CATEGORIES])[category]
            + CARDHOLDER_EFFECT * people.level[card]
            + SHOP_EFFECT * world.merchants.level[merchant]
            + NOISE * rng.standard_normal(len(card))
        )
        genuine = np.full(len(card), GENUINE)
        payments = Payments(
            number=hashed(world.seed, Purpose.IDENTIFIERS, day, np.arange(len(card))),
            time_ms=time,
            card=card,
            cents=genuine,
            merchant=merchant,
            city=shown,
            channel=np.where(online, ONLINE_CHANNEL, CHIP),
            device=np.zeros(len(card), dtype=np.uint64),
            scheme=genuine,
            attack=genuine,
        )
        return payments, level

    def _pay(self, plan: Payments, cents: np.ndarray, day: int) -> Payments:
        """Adds the amount, how the card was read and the device of online payments."""
        people, seed = self.world.cardholders, self.world.seed
        rng = draws(seed, Purpose.AMOUNTS, day)
        online = plan.channel == ONLINE_CHANNEL
        luck, second = rng.random((2, len(plan)))

        number = ((second < 0.25) & (people.devices[plan.card] > 1)).astype(np.int64)
        device = self.device(plan.card, number, day)
        borrowed = hashed(seed, Purpose.DEVICES, plan.number)
        device = np.where(luck < UNKNOWN_DEVICE + BORROWED_DEVICE, borrowed, device)
        device = np.where(~online | (luck < UNKNOWN_DEVICE), np.uint64(NO_DEVICE), device)

        home = self.world.cities.country[people.home[plan.card]]
        abroad = self.world.cities.country[plan.city] != home
        swiped = second < np.where(abroad, SWIPE_SHARE_ABROAD, SWIPE_SHARE_HOME)
        tapped = (cents <= CONTACTLESS_LIMIT_CENTS) & (luck < CONTACTLESS_SHARE)
        channel = np.where(swiped, SWIPE, np.where(tapped, CONTACTLESS, CHIP))
        return Payments(
            plan.number,
            plan.time_ms,
            plan.card,
            cents,
            plan.merchant,
            plan.city,
            np.where(online, ONLINE_CHANNEL, channel),
            device,
            plan.scheme,
            plan.attack,
        )

    def _credits(self, day: int, level: float) -> Payments:
        """Genuine payments that look like a bot's: small, equal and minutes apart.

        They come from the cardholder's own phone and go to one of a few shops.
        """
        world, people = self.world, self.world.cardholders
        rng = draws(world.seed, Purpose.CHANGES, day, 0)
        paying = people.paying(day)
        player = paying[rng.random(len(paying)) < PLAYERS * level]
        count = rng.integers(CREDITS.start, CREDITS.stop, len(player))
        cents = rng.choice(CREDIT_CENTS, len(player), p=CREDIT_CHANCES)
        begins = self._rhythm.times(day, rng.random(len(player)))

        row = np.repeat(np.arange(len(player)), count)
        first = np.cumsum(count) - count
        pause = rng.exponential(CREDIT_PAUSE_MINUTES * 60_000, len(row))
        pause[first] = 0
        passed = np.cumsum(pause)
        card = player[row]
        shop = (fixed(world.seed, Purpose.CHANGES, card) * GAME_SHOPS).astype(np.int64)
        genuine = np.full(len(row), GENUINE)
        return Payments(
            number=hashed(world.seed, Purpose.CHANGES, day, np.arange(len(row))),
            time_ms=begins[row] + (passed - passed[first][row]).astype(np.int64),
            card=card,
            cents=cents[row],
            merchant=world.merchants.first[len(world.cities), CATEGORY["digital_goods"]] + shop,
            city=people.home[card],
            channel=np.full(len(row), ONLINE_CHANNEL),
            device=self.device(card, 0, day),
            scheme=genuine,
            attack=genuine,
        )
