"""Random numbers that depend only on what they are for.

The simulation must give the same payments whenever it is run, in whole or in part. So no
generator is shared: each day and purpose has its own (`draws`), and facts that would need a
large table, such as a cardholder's favourite shops, are hashed when they are read (`fixed`).
"""

from __future__ import annotations

from enum import IntEnum

import numpy as np


class Purpose(IntEnum):
    CITIES = 0
    MERCHANTS = 1
    CARDHOLDERS = 2
    TRIPS = 3
    PURCHASES = 4
    BURSTS = 5
    ATTACKS = 6
    REPORTS = 7
    CLAIMS = 8
    AMOUNTS = 9
    INCIDENTS = 10
    FAVOURITES = 11
    DEVICES = 12
    IDENTIFIERS = 13
    # `hashed` adds the first key to the purpose, so 14 on a day would repeat 13 on the next.
    CHANGES = 1 << 40


def draws(seed: int, purpose: Purpose, *keys: int) -> np.random.Generator:
    """A generator for one purpose, and for one day of it if a day is given."""
    return np.random.default_rng([seed, purpose, *keys])


def hashed(seed: int, purpose: Purpose, *keys: np.ndarray | int) -> np.ndarray:
    """64 random bits per combination of keys (the SplitMix64 finalizer, chained).

    Steele, Lea and Flood (2014), Fast splittable pseudorandom number generators,
    https://doi.org/10.1145/2660193.2660195. The constants and the shifts are those of Vigna's
    version, https://prng.di.unimi.it/splitmix64.c
    """
    value = np.array([seed * 64 + purpose], dtype=np.uint64)
    for key in keys:
        value = value + np.uint64(0x9E3779B97F4A7C15) + np.asarray(key).astype(np.uint64)
        value = (value ^ (value >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
        value = (value ^ (value >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
        value = value ^ (value >> np.uint64(31))
    return value


def fixed(seed: int, purpose: Purpose, *keys: np.ndarray | int) -> np.ndarray:
    """A uniform number in [0, 1) per combination of keys."""
    return (hashed(seed, purpose, *keys) >> np.uint64(11)) * 2.0**-53
