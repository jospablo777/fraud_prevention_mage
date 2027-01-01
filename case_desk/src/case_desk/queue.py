"""Which open cases come first, and which of them the list shows.

The day of an analyst ends before the queue does, so the order decides which fraud is found.
By probability, the first cases hold the most frauds, and many of them are small. By expected
loss, they hold the most money. The order by level has the red cases before the amber ones and
the green ones, and the largest loss first in each, which comes close to both.
`benchmarks/cases.py` counts what the first cases of a day hold in each order.

Sources:
  Chandak and Verma (2023), Augmenting our content moderation efforts through machine learning and
      dynamic content prioritization, LinkedIn, what a queue in the order of arrival costs,
      https://engineering.linkedin.com/blog/2023/augmenting-our-content-moderation-efforts-through-machine-learni
  King and Gotimer (2020), How We Review Content, Meta, an order by the size of the harm and its
      likelihood, https://about.fb.com/news/2020/08/how-we-review-content/
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal, get_args

from fraud_prevention_pipeline.risk import LEVELS, level

type Row = Mapping[str, Any]

Order = Literal["level", "risk", "loss", "newest"]
Filter = Literal["all", "high", "medium", "low", "unusual", "differs", "waiting"]

LONGEST = 150  # cases in an answer. A filter or the search brings up the others.
PLACE = {one.name: place for place, one in enumerate(reversed(LEVELS))}

KEYS: dict[Order, Callable[[Row], Any]] = {
    "level": lambda one: (PLACE[one["level"]], -one["expected_loss"]),
    "risk": lambda one: (-one["probability"], -one["expected_loss"]),
    "loss": lambda one: -one["expected_loss"],
    "newest": lambda one: -one["event_time"].timestamp(),
}


def _passes(one: Row, only: Filter) -> bool:
    match only:
        case "all":
            return True
        case "unusual":
            return bool(one["unusual"])
        case "differs":
            return one["second"] not in (None, one["level"])
        case "waiting":
            return one["state"] not in (None, "open")
    return one["level"] == only


def sort(rows: Sequence[dict[str, Any]], order: Order, only: Filter) -> dict[str, Any]:
    """The first cases of a list, and what stands above it.

    `counts` says how many open cases pass each filter. `groups` has the headings with the
    number of their cases and the sum of their expected loss: one per level if the order has
    levels, else one for all.
    """
    for one in rows:
        one["level"] = level(one["probability"]).name
        one["second"] = None if one["second"] is None else level(one["second"]).name
    shown = sorted((one for one in rows if _passes(one, only)), key=KEYS[order])
    groups: dict[str | None, dict[str, Any]] = {}
    for one in shown:
        name = one["level"] if order == "level" else None
        group = groups.setdefault(name, {"level": name, "cases": 0, "loss": 0.0})
        group["cases"] += 1
        group["loss"] += one["expected_loss"]
    return {
        "counts": {name: sum(_passes(one, name) for one in rows) for name in get_args(Filter)},
        "groups": list(groups.values()),
        "cases": shown[:LONGEST],
    }
