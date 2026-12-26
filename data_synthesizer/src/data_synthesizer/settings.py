"""Configuration, read from environment variables of the same name in upper case."""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from data_synthesizer.simulation import IMITATION


class Settings(BaseSettings):
    # compose.yaml passes on every variable, empty if .env does not set it.
    model_config = SettingsConfigDict(env_ignore_empty=True)

    kafka_bootstrap: str = "localhost:9092"
    payments_topic: str = "payments"
    reports_topic: str = "fraud-reports"
    clock_topic: str = "simulator-clock"
    auto_start: bool = True

    seed: int = Field(default=1, ge=0, description="Another seed is another bank")
    cards: int = Field(default=20_000, ge=100, le=100_000)
    payments_per_day: float = Field(default=2.5, gt=0, description="Of a card, on average")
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
