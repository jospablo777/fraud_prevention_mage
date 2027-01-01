"""Configuration, read from environment variables of the same name in upper case."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Self

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from data_synthesizer.scenario import MOST_CARDS, MOST_PAYMENTS, MOST_PER_CARD, Scenario, files
from data_synthesizer.simulation import IMITATION


class Settings(BaseSettings):
    # compose.yaml passes on every variable, empty if .env does not set it.
    model_config = SettingsConfigDict(env_ignore_empty=True)

    kafka_bootstrap: str = "localhost:9092"
    payments_topic: str = "payments"
    reports_topic: str = "fraud-reports"
    clock_topic: str = "simulator-clock"
    auto_start: bool = True
    allowed_hosts: str = Field(
        default="127.0.0.1,localhost", description="Names of this server, with commas"
    )

    scenario: str = Field(
        default="", description="File of the folder, without its ending, that the bank starts with"
    )
    scenarios_folder: Path = Path("/scenarios")

    seed: int = Field(default=1, ge=0, description="Another seed is another bank")
    cards: int = Field(default=20_000, ge=100, le=MOST_CARDS)
    payments_per_day: float = Field(
        default=2.5, gt=0, le=MOST_PER_CARD, description="Of a card, on average"
    )
    imitation: float = Field(
        default=IMITATION, ge=0, le=1, description="Chance that a fraudster copies a habit"
    )
    fraud_share: float | None = Field(
        default=None, ge=0, lt=0.5, description="Of payments. Default: the data set's"
    )

    speed: float = Field(default=60.0, gt=0, le=100_000, description="60: a day in 24 minutes")
    history_days: int = Field(
        default=42, ge=0, le=56, description="Days published at once before live payments start"
    )
    reader_group: str = Field(
        default="", description="Consumer group that the simulation waits for. Empty: none"
    )
    max_lead_hours: float = Field(
        default=12, ge=1, description="Of simulated time, ahead of this group's slowest partition"
    )

    @model_validator(mode="before")
    @classmethod
    def _bank_of_the_scenario(cls, given: dict[str, Any]) -> dict[str, Any]:
        """What the scenario says about the bank. A variable that is set wins."""
        name = given.get("scenario")
        if not name:
            return given
        folder = given.get("scenarios_folder", cls.model_fields["scenarios_folder"].default)
        found = files(Path(folder))
        if name not in found:
            raise ValueError(f"{folder} has no scenario {name}. It has: {', '.join(found)}")
        bank = Scenario.read(found[name].read_text()).bank
        return bank.model_dump(exclude_none=True) | given

    @model_validator(mode="after")
    def _fits_the_containers(self) -> Self:
        if self.cards * self.payments_per_day > MOST_PAYMENTS:
            raise ValueError(f"A bank has {MOST_PAYMENTS:,} payments a day at most")
        return self

    def first_scenario(self) -> Scenario | None:
        """What the bank starts with. None if it starts calm."""
        if not self.scenario:
            return None
        return Scenario.read(files(self.scenarios_folder)[self.scenario].read_text())
