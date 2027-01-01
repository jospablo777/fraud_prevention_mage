"""Scenarios: YAML files that say what happens to the simulated bank, and when.

`python -m data_synthesizer.scenario` prints the schema that contracts/scenario.schema.json
holds, with which an editor completes the names. The folder `scenarios` holds the lessons of
the monitoring lab.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Annotated, Any, Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from data_synthesizer.changes import NAMES, Change, Shape
from data_synthesizer.rhythm import START_HOUR, day_of, day_start
from data_synthesizer.simulation import LIVE_DAY, Incident, Simulation

HOUR_MS = 3_600_000
SUFFIX = ".yaml"
SCHEMA_LINE = "# yaml-language-server: $schema=../contracts/scenario.schema.json\n"

# The largest bank has three times the cards and the daily payments of the standard one. The
# memory limits in compose.yaml were tested up to here.
MOST_CARDS, MOST_PAYMENTS = 60_000, 150_000
MOST_PER_CARD = 20
# A file written by hand starts within weeks. A saved one may come from a bank that ran for years.
LAST_DAY = 10_000

type Kind = Literal[*NAMES]
type IncidentKind = Literal["testing_campaign", "number_leak", "remote_access", "malformed"]
type Strength = Annotated[float, Field(gt=0, le=1, description="1 is the full effect")]
type ShapeDays = Annotated[
    int,
    Field(
        ge=1,
        le=90,
        description="How long a gradual change grows, a temporary one lasts, and each part of a "
        "recurring one with or without it",
    ),
]
type Attacks = Annotated[int, Field(ge=1, le=2_000, description="Messages, for `malformed`")]
type Minutes = Annotated[int, Field(ge=1, le=1_440, description="Of simulated time")]
type ScenarioDay = Annotated[
    int,
    Field(
        ge=1,
        le=LAST_DAY,
        description="1 is the first live day if the bank starts with this file, and the next "
        "day if it is running already",
    ),
]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ScenarioChange(Strict):
    kind: Kind
    strength: Strength = 1.0
    shape: Shape = "sudden"
    days: ShapeDays = 14
    first_day: ScenarioDay = 1
    last_day: ScenarioDay | None = None
    hidden: bool = Field(default=False, description="The page does not name it")

    @model_validator(mode="after")
    def _in_order(self) -> Self:
        if self.last_day is not None and self.last_day < self.first_day:
            raise ValueError("last_day is before first_day")
        return self


class ScenarioIncident(Strict):
    kind: IncidentKind
    day: ScenarioDay = 1
    hour: float = Field(default=12.0, ge=0, lt=24, description="In UTC. 14.5 is half past two")
    attacks: Attacks = 40
    minutes: Minutes = 120


class Bank(Strict):
    """What holds from the first payment on. Environment variables of these names win."""

    seed: int | None = Field(default=None, ge=0, description="Another seed is another bank")
    cards: int | None = Field(default=None, ge=100, le=MOST_CARDS)
    payments_per_day: float | None = Field(
        default=None, gt=0, le=MOST_PER_CARD, description="Of a card, on average"
    )
    imitation: float | None = Field(
        default=None, ge=0, le=1, description="Chance that a fraudster copies a habit"
    )
    fraud_share: float | None = Field(default=None, ge=0, lt=0.5, description="Of payments")
    history_days: int | None = Field(default=None, ge=0, le=56)


class Scenario(Strict):
    title: str
    story: str = Field(default="", description="What happens at the bank")
    task: str = Field(default="", description="What the reader should find out")
    answer: str = Field(default="", description="What the monitoring shows. Hidden at first")
    bank: Bank = Bank()
    speed: float | None = Field(
        default=None, gt=0, le=100_000, description="Simulated seconds per second"
    )
    skip_days: int = Field(
        default=0, ge=0, le=60, description="Days that go out at full speed, from the first one on"
    )
    changes: list[ScenarioChange] = []
    incidents: list[ScenarioIncident] = []

    @classmethod
    def read(cls, text: str | bytes) -> Self:
        """Raises ValueError with one line per mistake."""
        try:
            return cls.model_validate(yaml.safe_load(text) or {})
        except yaml.YAMLError as error:
            raise ValueError(f"This is no YAML: {error}") from error
        except ValidationError as error:
            raise ValueError("\n".join(_mistakes(error))) from error

    def changes_from(self, first_day: int) -> list[Change]:
        """The changes, if day 1 of the scenario is a given day of the simulation."""
        return [
            Change(
                kind=one.kind,
                start_day=first_day + one.first_day - 1,
                strength=one.strength,
                shape=one.shape,
                days=one.days,
                end_day=None if one.last_day is None else first_day + one.last_day,
                hidden=one.hidden,
            )
            for one in self.changes
        ]

    def incidents_from(self, first_day: int) -> list[Incident]:
        return [
            Incident(
                kind=one.kind,
                start_ms=day_start(first_day + one.day - 1)
                + round((one.hour - START_HOUR) % 24 * HOUR_MS),
                attacks=one.attacks,
                minutes=one.minutes,
            )
            for one in self.incidents
        ]


def saved(title: str, simulation: Simulation, history_days: int, speed: float) -> str:
    """A running bank as a file. A bank that starts with it makes the same payments.

    What is hidden stays out, with a comment that says so.
    """
    changes: list[dict[str, Any]] = []
    hidden = 0
    for change in simulation.changes:
        hidden += change.hidden and not change.called_off
        if change.called_off or change.hidden:
            continue
        entry = ScenarioChange(
            kind=change.kind,
            strength=change.strength,
            shape=change.shape,
            days=change.days,
            first_day=change.start_day - LIVE_DAY + 1,
            last_day=None if change.end_day is None else change.end_day - LIVE_DAY,
        )
        changes.append(entry.model_dump(exclude_defaults=True))
    incidents: list[dict[str, Any]] = []
    for incident in simulation.incidents:
        day = day_of(incident.start_ms)
        hour = ((incident.start_ms - day_start(day)) / HOUR_MS + START_HOUR) % 24
        entry = ScenarioIncident(
            kind=incident.kind,
            day=day - LIVE_DAY + 1,
            hour=round(hour, 7),  # less than a millisecond
            attacks=incident.attacks,
            minutes=incident.minutes,
        )
        incidents.append(entry.model_dump())
    bank = {name: value for name, value in simulation.parameters.items() if value is not None}
    content = {
        "title": title or "My scenario",
        "bank": bank | {"history_days": history_days},
        "speed": speed,
        "changes": changes,
        "incidents": incidents,
    }
    text = yaml.safe_dump(content, sort_keys=False, allow_unicode=True)
    note = f"# Hidden changes left out: {hidden}\n" if hidden else ""
    return SCHEMA_LINE + note + text


def files(folder: Path) -> dict[str, Path]:
    """The scenarios of a folder by name, in the order of their names."""
    return {path.stem: path for path in sorted(folder.glob(f"*{SUFFIX}"))}


def schema() -> str:
    """The contract of the files."""
    content = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "description": "What happens to the simulated bank, and when. docs/monitoring-lab.md "
        "shows examples.",
    }
    return json.dumps(content | Scenario.model_json_schema(), indent=2) + "\n"


def _mistakes(error: ValidationError) -> Iterable[str]:
    for one in error.errors():
        place = ".".join(str(part) for part in one["loc"])
        yield f"{place or 'the file'}: {one['msg']}"


if __name__ == "__main__":
    print(schema(), end="")
