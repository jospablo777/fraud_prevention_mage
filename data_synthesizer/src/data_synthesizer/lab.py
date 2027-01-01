"""The part of the API behind the page of the simulated bank: scenarios, days and people."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends, HTTPException, Path, Query, status
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from data_synthesizer import calibration
from data_synthesizer.attacks import SCHEMES
from data_synthesizer.changes import NAMES
from data_synthesizer.rhythm import day_of
from data_synthesizer.runner import Runner
from data_synthesizer.scenario import (
    LAST_DAY,
    MOST_PAYMENTS,
    Bank,
    Scenario,
    Strength,
    files,
    saved,
)
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import LIVE_DAY, Simulation
from data_synthesizer.studio import cardholder, compare, picture, truth
from data_synthesizer.world import CATEGORIES, CITIES

YAML = "application/yaml"


class Preview(BaseModel):
    changes: dict[str, Strength] = Field(default={}, description="Strength by kind")
    bank: Bank = Bank()
    day: int | None = Field(default=None, ge=0, le=LAST_DAY, description="Default: today")


class ScenarioFile(BaseModel):
    name: str
    title: str
    story: str
    task: str
    answer: str
    kinds: list[str]
    days: int = Field(description="That it sends at full speed. The rest comes hour by hour")
    error: str | None = None


class Loaded(BaseModel):
    title: str
    first_day: int = Field(description="Of the simulation, as in /days/{day}")
    changes: int
    incidents: int


def knows_the_day(runner: Runner) -> Callable[[], None]:
    """For the requests that start or end something, which need a day to do it on."""

    def check() -> None:
        if runner.connecting:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "Kafka has not told yet which day it is at the bank. Try again in a moment",
            )

    return check


def router(runner: Runner, settings: Settings) -> APIRouter:
    api = APIRouter()
    day_known = [Depends(knows_the_day(runner))]
    studio = ThreadPoolExecutor(1, "studio")
    calm_day = last_only(lambda day: picture(runner.simulation.altered([]), day))
    other_bank = last_only(lambda *parameters: Simulation(**dict(parameters)))

    async def alone[Made](make: Callable[..., Made], *wanted: Any) -> Made:
        """One after the other, because each needs memory for a whole day of payments."""
        return await asyncio.wrap_future(studio.submit(make, *wanted))

    def bank() -> dict[str, float]:
        """The settings of this bank. The share of fraud is a number also if nobody chose one."""
        chosen = runner.simulation.parameters | {"history_days": runner.history_days}
        if chosen["fraud_share"] is None:
            chosen["fraud_share"] = calibration.load().fraud_share
        return chosen

    def load(scenario: Scenario) -> Loaded:
        here = bank()
        other = {
            name: value
            for name, value in scenario.bank.model_dump(exclude_none=True).items()
            if value != here[name]
        }
        if other:
            wanted = ", ".join(f"{name} {value:g}" for name, value in other.items())
            raise HTTPException(
                status.HTTP_409_CONFLICT,
                f"This scenario is for another bank ({wanted}), and Kafka holds the payments of "
                "this one. Start again with it: make clean, then make up SCENARIO=<file>",
            )
        first_day = runner.next_day
        runner.load(scenario)
        return Loaded(
            title=scenario.title,
            first_day=first_day,
            changes=len(scenario.changes),
            incidents=len(scenario.incidents),
        )

    @api.get("/world")
    async def world() -> dict[str, Any]:
        """What stays the same: the settings of the bank, its cities, shops and frauds."""
        homes = [share for *_, share in CITIES]
        return {
            "settings": bank(),
            "live_day": LIVE_DAY,
            "shops": len(runner.simulation.world.merchants),
            "cities": [
                {
                    "name": name,
                    "country": country,
                    "latitude": latitude,
                    "longitude": longitude,
                    "home": share / sum(homes),
                }
                for name, country, latitude, longitude, share in CITIES
            ],
            "categories": [name for name, *_ in CATEGORIES],
            "schemes": [{"name": scheme.name, "story": scheme.story} for scheme in SCHEMES],
        }

    @api.post("/preview")
    async def preview(wanted: Preview) -> dict[str, Any]:
        """A day of this bank next to the same day with changes. Nothing is sent."""
        if unknown := set(wanted.changes) - set(NAMES):
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, f"No such change: {', '.join(unknown)}"
            )
        here = runner.simulation.parameters
        asked = here | wanted.bank.model_dump(exclude_none=True, exclude={"history_days"})
        if asked["cards"] * asked["payments_per_day"] > MOST_PAYMENTS:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                f"A bank has {MOST_PAYMENTS:,} payments a day at most",
            )
        day = day_of(runner.time_ms) if wanted.day is None else wanted.day

        def both() -> dict[str, Any]:
            chosen = runner.simulation if asked == here else other_bank(*asked.items())
            return compare(calm_day(day), chosen, wanted.changes, day)

        return await alone(both)

    @api.get("/days/{day}")
    async def look_at_day(
        day: Annotated[int, Path(ge=0, le=LAST_DAY)],
        limit: Annotated[int, Query(ge=0, le=10_000)] = 20,
        only_fraud: bool = False,
    ) -> dict[str, Any]:
        """A simulated day with the truth that no message carries: the scheme of each payment."""
        return await alone(truth, runner.simulation, day, limit, only_fraud)

    @api.get("/cardholders/{card}")
    async def look_at_cardholder(
        card: Annotated[int, Path(ge=0)], days: Annotated[int, Query(ge=1, le=60)] = 28
    ) -> dict[str, Any]:
        """Who a cardholder is, and the card's payments with the fraud among them."""
        found = await alone(cardholder, runner.simulation, card, day_of(runner.time_ms), days)
        if found is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"There is no card {card}")
        return found

    @api.get("/scenarios")
    def scenarios() -> list[ScenarioFile]:
        """The files of the folder."""
        return [_described(name, path.read_text()) for name, path in _files(settings).items()]

    @api.get("/scenarios/{name}", response_class=PlainTextResponse)
    def scenario_text(name: str) -> str:
        return _text(settings, name)

    @api.post(
        "/scenarios/{name}/start", status_code=status.HTTP_201_CREATED, dependencies=day_known
    )
    async def start_scenario(name: str) -> Loaded:
        """Load a file of the folder. Its first day is the next one."""
        return load(_read(_text(settings, name)))

    @api.post("/scenario", status_code=status.HTTP_201_CREATED, dependencies=day_known)
    async def load_scenario(text: Annotated[bytes, Body(media_type=YAML)]) -> Loaded:
        """Load a scenario from its text. It replaces the changes in force."""
        return load(_read(text))

    @api.get("/scenario", response_class=PlainTextResponse, dependencies=day_known)
    async def save_scenario() -> PlainTextResponse:
        """This bank as a file. A bank that starts with it makes the same payments."""
        text = saved(runner.scenario, runner.simulation, runner.history_days, runner.clock.speed)
        return PlainTextResponse(text, media_type=YAML)

    return api


def last_only[Made](make: Callable[..., Made]) -> Callable[..., Made]:
    """Keeps the last result. `lru_cache(1)` would hold it in memory while the next one is made."""
    kept: dict[tuple[Any, ...], Made] = {}

    def made(*wanted: Any) -> Made:
        if wanted not in kept:
            kept.clear()
            kept[wanted] = make(*wanted)
        return kept[wanted]

    return made


def _files(settings: Settings) -> dict[str, Any]:
    return files(settings.scenarios_folder)


def _text(settings: Settings, name: str) -> str:
    found = _files(settings)
    if name not in found:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"There is no scenario {name}")
    return found[name].read_text()


def _read(text: str | bytes) -> Scenario:
    try:
        return Scenario.read(text)
    except ValueError as error:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, str(error)) from error


def _described(name: str, text: str) -> ScenarioFile:
    try:
        scenario = Scenario.read(text)
    except ValueError as error:
        return ScenarioFile(
            name=name, title=name, story="", task="", answer="", kinds=[], days=0, error=str(error)
        )
    return ScenarioFile(
        name=name,
        title=scenario.title,
        story=scenario.story,
        task=scenario.task,
        answer=scenario.answer,
        kinds=[one.kind for one in scenario.changes if not one.hidden],
        days=scenario.skip_days,
    )
