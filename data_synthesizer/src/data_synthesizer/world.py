"""Who exists: cities, merchants and cardholders.

All of it follows from the seed and stays the same for the whole simulation. The shares and
levels in this module are assumptions. What comes from real payments is in `calibration`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Self

import numpy as np

from data_synthesizer.chance import Purpose, draws, fixed

# name, country, latitude, longitude, share of the cardholders who live there (0: abroad)
CITIES = (
    ("Brussels", "BE", 50.85, 4.35, 8),
    ("Antwerp", "BE", 51.22, 4.40, 4),
    ("Ghent", "BE", 51.05, 3.72, 3),
    ("Liège", "BE", 50.63, 5.57, 2),
    ("Paris", "FR", 48.86, 2.35, 10),
    ("Lille", "FR", 50.63, 3.06, 3),
    ("Lyon", "FR", 45.76, 4.84, 4),
    ("Marseille", "FR", 43.30, 5.37, 4),
    ("Amsterdam", "NL", 52.37, 4.90, 5),
    ("Rotterdam", "NL", 51.92, 4.48, 4),
    ("Berlin", "DE", 52.52, 13.40, 7),
    ("Cologne", "DE", 50.94, 6.96, 4),
    ("Hamburg", "DE", 53.55, 9.99, 4),
    ("Munich", "DE", 48.14, 11.58, 4),
    ("Madrid", "ES", 40.42, -3.70, 7),
    ("Barcelona", "ES", 41.39, 2.17, 5),
    ("Valencia", "ES", 39.47, -0.38, 3),
    ("Lisbon", "PT", 38.72, -9.14, 3),
    ("Porto", "PT", 41.15, -8.61, 2),
    ("Milan", "IT", 45.46, 9.19, 5),
    ("Rome", "IT", 41.90, 12.50, 5),
    ("Vienna", "AT", 48.21, 16.37, 4),
    ("London", "GB", 51.51, -0.13, 0),
    ("Athens", "GR", 37.98, 23.73, 0),
    ("Istanbul", "TR", 41.01, 28.98, 0),
    ("Marrakesh", "MA", 31.63, -7.99, 0),
    ("Dubai", "AE", 25.20, 55.27, 0),
    ("New York", "US", 40.71, -74.01, 0),
    ("Miami", "US", 25.76, -80.19, 0),
    ("Toronto", "CA", 43.65, -79.38, 0),
    ("Mexico City", "MX", 19.43, -99.13, 0),
    ("San José", "CR", 9.93, -84.08, 0),
    ("São Paulo", "BR", -23.55, -46.63, 0),
    ("Cape Town", "ZA", -33.92, 18.42, 0),
    ("Mumbai", "IN", 19.08, 72.88, 0),
    ("Bangkok", "TH", 13.76, 100.50, 0),
    ("Singapore", "SG", 1.35, 103.82, 0),
    ("Tokyo", "JP", 35.68, 139.69, 0),
)

# category, share of payments in person, share of payments online, amount level
CATEGORIES = (
    ("groceries", 0.34, 0.00, 0.15),
    ("restaurants", 0.20, 0.00, -0.25),
    ("transport", 0.13, 0.00, -1.50),
    ("fuel", 0.08, 0.00, 0.70),
    ("pharmacy", 0.07, 0.00, -0.35),
    ("leisure", 0.06, 0.00, 0.10),
    ("clothing", 0.07, 0.10, 0.75),
    ("electronics", 0.05, 0.08, 1.30),
    ("marketplace", 0.00, 0.36, 0.35),
    ("digital_goods", 0.00, 0.24, -1.10),
    ("food_delivery", 0.00, 0.14, 0.00),
    ("travel", 0.00, 0.08, 1.70),
)
CATEGORY = {name: number for number, (name, *_) in enumerate(CATEGORIES)}

# A tenth of the cards is issued during the first 120 days.
NEW_CARDS, CARD_DAYS = 0.1, 120

# Share of the cardholders at home who leave in a fortnight of the full holiday season, on
# top of the usual eighth
HOLIDAYS = 0.35

# Not every device belongs to one card. Couples share a tablet, and phones of a popular model
# with factory settings cannot be told apart.
COUPLES = 0.15
COMMON_PHONES, COMMON_MODELS = 0.01, 16


@dataclass(frozen=True, slots=True)
class Cities:
    name: np.ndarray
    country: np.ndarray
    latitude: np.ndarray
    longitude: np.ndarray
    homes: np.ndarray
    neighbour: np.ndarray  # another city of the same country, or the city itself

    @classmethod
    def build(cls) -> Self:
        name, country, latitude, longitude, homes = map(np.array, zip(*CITIES, strict=True))
        neighbour = np.arange(len(name))
        for code in np.unique(country):
            same = np.flatnonzero(country == code)
            neighbour[same] = np.roll(same, -1)
        return cls(name, country, latitude, longitude, homes / homes.sum(), neighbour)

    def __len__(self) -> int:
        return len(self.name)


@dataclass(frozen=True, slots=True)
class Merchants:
    """Shops lie in blocks, one per city and category. The last row of blocks is online."""

    first: np.ndarray  # (cities + 1, categories): number of the block's first merchant
    count: np.ndarray  # (cities + 1, categories)
    category: np.ndarray  # (merchants,)
    level: np.ndarray  # (merchants,): how expensive the shop is

    @classmethod
    def build(cls, seed: int, cities: Cities, merchants: int) -> Self:
        in_person, online = (np.array([row[1 + side] for row in CATEGORIES]) for side in (0, 1))
        # Nine in ten shops of the cities are in home cities. The cities abroad share the rest.
        cities_share = np.where(
            cities.homes > 0, 0.9 * cities.homes, 0.1 / (cities.homes == 0).sum()
        )
        share = np.vstack([0.8 * np.outer(cities_share, in_person), 0.2 * online])
        count = np.where(share > 0, np.maximum(2, np.round(share * merchants)), 0).astype(np.int64)
        first = np.cumsum(count.ravel()) - count.ravel()
        category = np.repeat(np.tile(np.arange(len(CATEGORIES)), len(count)), count.ravel())
        level = draws(seed, Purpose.MERCHANTS).standard_normal(len(category))
        return cls(first.reshape(count.shape), count, category, level)

    def __len__(self) -> int:
        return len(self.category)

    def pick(self, place: np.ndarray, category: np.ndarray, rank: np.ndarray) -> np.ndarray:
        """The merchant at a rank in [0, 1) of its block. Squared ranks make some shops busy."""
        position = (rank**2 * self.count[place, category]).astype(np.int64)
        return self.first[place, category] + position


@dataclass(frozen=True, slots=True)
class Cardholders:
    """One value per card."""

    home: np.ndarray  # city
    payments_per_day: np.ndarray
    online_share: np.ndarray
    usual_time: np.ndarray  # (cards, 2): two ranks of the day around which the card pays
    level: np.ndarray  # how much the cardholder spends
    loyalty: np.ndarray  # share of payments at a favourite shop
    tastes: np.ndarray  # (cards, 2, categories): cumulative shares in person and online
    phone: np.ndarray  # number behind the first device's identity. Some cards share one
    devices: np.ndarray  # one or two
    proxy: np.ndarray  # city where the card's private network ends, or -1
    trips: np.ndarray  # chance of a trip abroad in a fortnight
    opened: np.ndarray  # first day of the card. Most are older than the simulation

    @classmethod
    def build(cls, seed: int, cities: Cities, cards: int, payments_per_day: float) -> Self:
        rng = draws(seed, Purpose.CARDHOLDERS)
        activity = rng.gamma(2.0, 0.5, cards)
        shares = np.array([[row[1] for row in CATEGORIES], [row[2] for row in CATEGORIES]])
        tastes = shares * np.exp(0.7 * rng.standard_normal((cards, 2, len(CATEGORIES))))
        proxy = np.where(rng.random(cards) < 0.05, rng.integers(len(cities), size=cards), -1)
        number = np.arange(cards)
        couple = np.repeat(rng.random((cards + 1) // 2) < COUPLES, 2)[:cards]
        household = np.where(couple, number - number % 2, number)
        model = cards + (rng.random(cards) ** 2 * COMMON_MODELS).astype(np.int64)
        return cls(
            home=rng.choice(len(cities), size=cards, p=cities.homes)[household],
            payments_per_day=payments_per_day * activity / activity.mean(),
            online_share=rng.beta(2, 4, cards),
            usual_time=rng.random((cards, 2)),
            level=rng.standard_normal(cards),
            loyalty=rng.beta(8, 3, cards),
            tastes=np.cumsum(tastes / tastes.sum(axis=2, keepdims=True), axis=2),
            phone=np.where(rng.random(cards) < COMMON_PHONES, model, household),
            devices=1 + (rng.random(cards) < 0.4),
            proxy=proxy,
            trips=rng.beta(1, 7, cards),
            opened=np.where(rng.random(cards) < NEW_CARDS, rng.integers(CARD_DAYS, size=cards), 0),
        )

    def paying(self, day: int) -> np.ndarray:
        """Numbers of the cards that exist on a day."""
        return np.flatnonzero(self.opened <= day)

    def __len__(self) -> int:
        return len(self.home)


@dataclass(frozen=True, slots=True)
class World:
    seed: int
    cities: Cities
    merchants: Merchants
    cardholders: Cardholders

    @classmethod
    def build(
        cls, seed: int, cards: int = 20_000, merchants: int = 3_000, payments_per_day: float = 2.5
    ) -> Self:
        cities = Cities.build()
        return cls(
            seed,
            cities,
            Merchants.build(seed, cities, merchants),
            Cardholders.build(seed, cities, cards, payments_per_day),
        )

    def favourite(
        self, card: np.ndarray, category: np.ndarray, online: np.ndarray, choice: np.ndarray
    ) -> np.ndarray:
        """One of the two shops of a category that the cardholder returns to, near home."""
        place = np.where(online, len(self.cities), self.cardholders.home[card])
        rank = fixed(self.seed, Purpose.FAVOURITES, card, category, online, choice)
        return self.merchants.pick(place, category, rank)

    def trip(self, day: int, season: float = 0.0) -> np.ndarray:
        """The city abroad where each cardholder is on a day, or -1."""
        fortnight, today = divmod(day, 14)
        rng = draws(self.seed, Purpose.TRIPS, fortnight)
        cards = len(self.cardholders)
        chance = self.cardholders.trips
        leaves = rng.random(cards) < chance + (1 - chance) * HOLIDAYS * season
        start, nights = rng.integers(0, 11, cards), rng.integers(2, 8, cards)
        city = rng.integers(len(self.cities), size=cards)
        abroad = self.cities.country[city] != self.cities.country[self.cardholders.home]
        away = leaves & abroad & (start <= today) & (today < start + nights)
        return np.where(away, city, -1)
