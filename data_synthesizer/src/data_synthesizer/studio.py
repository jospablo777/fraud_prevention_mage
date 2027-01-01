"""What the page of the simulated bank draws: how a day comes about, step by step.

The page shows two pictures, of the calm bank and of a changed one. The changes are taken as
if they had been in force for long, so the page shows where a change leads. The fraud of a
single day is too little for a chart, so it adds up four weeks.
"""

from __future__ import annotations

from typing import Any

import numpy as np

from data_synthesizer.attacks import CARD_TESTING, SCHEMES
from data_synthesizer.changes import Change, Levels
from data_synthesizer.payments import GENUINE, NO_DEVICE, ONLINE, Payments, card_id
from data_synthesizer.rhythm import START_HOUR, day_start
from data_synthesizer.simulation import Population, Simulation
from data_synthesizer.world import CATEGORIES

HOUR_MS, DAY_MS = 3_600_000, 86_400_000
FRAUD_DAYS = 28
REPORT_AGES = 31  # days for which the page follows the reports of a payment

# Amounts from 0.50 to 5,000, ten bins for each factor of ten.
AMOUNT_EDGES = np.round(np.geomspace(0.5, 5_000, 41), 2)


def compare(
    calm: dict[str, Any], bank: Simulation, strengths: dict[str, float], day: int
) -> dict[str, Any]:
    """The picture of a calm day next to one with changes, by kind, at their full level."""
    since = max(0, day - 2 * FRAUD_DAYS)
    changes = [Change(kind, since, strength) for kind, strength in strengths.items()]
    after = bank.altered(changes)
    return {
        "hours": [(START_HOUR + hour) % 24 for hour in range(24)],
        "amount_edges": AMOUNT_EDGES.tolist(),
        "calm": calm,
        "changed": picture(after, day),
        "example": example(after, day),
    }


def picture(simulation: Simulation, day: int) -> dict[str, Any]:
    """The numbers of one day, in the order in which it comes about."""
    made, sent = simulation.made(day), simulation.payments(day)
    levels, world = simulation.levels(day), simulation.world
    populations = simulation.populations(day)
    online = sent.channel == ONLINE
    return {
        "cards": sum(len(one.purchases.world.cardholders.paying(day)) for one in populations),
        "joined": sum(len(one.purchases.world.cardholders.paying(day)) for one in populations[1:]),
        "payments": len(sent),
        "amount": float(made.cents.sum() / 100),
        "fraud": int(sent.is_fraud.sum()),
        "abroad": _abroad(populations, day, levels),
        "cities": np.bincount(sent.city, minlength=len(world.cities)).tolist(),
        "in_person": _by_hour(sent[~online], day),
        "online": _by_hour(sent[online], day),
        "amounts": np.histogram(
            np.clip(sent.cents / 100, AMOUNT_EDGES[0], AMOUNT_EDGES[-1]), AMOUNT_EDGES
        )[0].tolist(),
        "categories": np.bincount(
            world.merchants.category[sent.merchant], minlength=len(CATEGORIES)
        ).tolist(),
        "without_device": float((sent.device[online] == NO_DEVICE).mean()),
        "wrong_amounts": int((made.cents != sent.cents).sum()),
        **_fraud(populations, day, levels),
        "reported": _reported(populations, day, levels),
    }


def example(simulation: Simulation, day: int) -> dict[str, Any]:
    """One payment: what happened, and what the shop sent. A wrong message, if there is one."""
    made, sent = simulation.made(day), simulation.payments(day)
    rows = np.flatnonzero((made.cents != sent.cents) | (made.device != sent.device))
    if not len(rows):
        rows = np.flatnonzero(sent.channel == ONLINE)
    row = rows[len(rows) // 2 : len(rows) // 2 + 1]
    [true], [told] = (list(all_[row].messages(simulation.world)) for all_ in (made, sent))
    return {"made": true, "sent": told}


def truth(simulation: Simulation, day: int, limit: int, only_fraud: bool) -> dict[str, Any]:
    """The first payments of a day with their schemes, and how many payments each scheme made."""
    payments = simulation.payments(day)
    rows = (payments[payments.is_fraud] if only_fraud else payments)[:limit]
    names = np.array([scheme.name for scheme in SCHEMES] + ["genuine"])
    schemes, counts = np.unique(names[payments.scheme], return_counts=True)
    return {
        "payments": len(payments),
        "schemes": dict(zip(schemes.tolist(), counts.tolist(), strict=True)),
        "sample": _with_schemes(simulation, rows),
    }


def cardholder(simulation: Simulation, card: int, day: int, days: int) -> dict[str, Any] | None:
    """Who a cardholder is, and what the card paid on some days up to a given one."""
    population = next(
        (
            one
            for one in simulation.populations(day)
            if 0 <= card - one.first_card < len(one.purchases.world.cardholders)
        ),
        None,
    )
    if population is None:
        return None
    world, row = population.purchases.world, card - population.first_card
    people, cities = world.cardholders, world.cities
    names = [name for name, *_ in CATEGORIES]
    payments = Payments.concat(
        [
            made[made.card == card]
            for made in (simulation.payments(one) for one in range(max(0, day - days + 1), day + 1))
        ]
    )
    hours = population.purchases.usual_hours(row)
    return {
        "card_id": card_id(card),
        "home": str(cities.name[people.home[row]]),
        "country": str(cities.country[people.home[row]]),
        "payments_per_day": float(people.payments_per_day[row]),
        "online_share": float(people.online_share[row]),
        "loyalty": float(people.loyalty[row]),
        "devices": int(people.devices[row]),
        "usual_hours": [round(hour, 1) for hour in hours],
        "favourite_categories": [
            names[place]
            for place in np.argsort(-np.diff(people.tastes[row, 0], prepend=0))[:3].tolist()
        ],
        "opened_day": int(people.opened[row]),
        "payments": _with_schemes(simulation, payments),
    }


def _with_schemes(simulation: Simulation, payments: Payments) -> list[dict[str, Any]]:
    messages = payments.messages(simulation.world)
    return [
        message | {"scheme": None if scheme == GENUINE else SCHEMES[scheme].name}
        for message, scheme in zip(messages, payments.scheme.tolist(), strict=True)
    ]


def _by_hour(payments: Payments, day: int) -> list[int]:
    return np.bincount((payments.time_ms - day_start(day)) // HOUR_MS, minlength=24).tolist()


def _abroad(populations: list[Population], day: int, levels: Levels) -> float:
    """Share of the cardholders who are in another country."""
    away = total = 0
    for population in populations:
        world = population.purchases.world
        paying = world.cardholders.paying(day)
        city = population.purchases.city(day, levels.travel_season)[paying]
        country = world.cities.country
        away += int((country[city] != country[world.cardholders.home[paying]]).sum())
        total += len(paying)
    return away / total


def _fraud(populations: list[Population], day: int, levels: Levels) -> dict[str, Any]:
    """The attacks of four weeks: how many of each scheme, and what they copy."""
    schemes = np.zeros(len(SCHEMES), dtype=np.int64)
    count = at_home = known_device = online = 0
    for population in populations:
        purchases = population.purchases
        for one in range(max(0, day - FRAUD_DAYS + 1), day + 1):
            payments = population.stolen(one, levels)
            _, first = np.unique(payments.attack, return_index=True)
            attacks = payments[first]
            schemes += np.bincount(attacks.scheme, minlength=len(SCHEMES))
            attacks = attacks[attacks.scheme != CARD_TESTING]  # bots copy nothing
            card = attacks.card - population.first_card
            count += len(attacks)
            at_home += int((attacks.city == purchases.city(one, levels.travel_season)[card]).sum())
            here = attacks.channel == ONLINE
            online += int(here.sum())
            own = purchases.device(card[here], 0, one)
            known_device += int((attacks.device[here] == own).sum())
    return {
        "schemes": (schemes / FRAUD_DAYS).tolist(),
        "near_cardholder": at_home / max(count, 1),
        "known_device": known_device / max(online, 1),
    }


def _reported(populations: list[Population], day: int, levels: Levels) -> list[float]:
    """Share of the fraudulent payments that the bank knows of after 0, 1, 2 … days."""
    known = np.zeros(REPORT_AGES)
    total = 0
    for population in populations:
        for one in range(max(0, day - FRAUD_DAYS + 1), day + 1):
            payments, reports = population.stolen(one, levels), population.told(one, levels)
            order = np.argsort(payments.number)
            place = order[np.searchsorted(payments.number[order], reports.number)]
            waited = (reports.time_ms - payments.time_ms[place]) / DAY_MS
            known += np.cumsum(np.histogram(waited, np.arange(REPORT_AGES + 1))[0])
            total += len(payments)
    return (known / max(total, 1)).round(4).tolist()
