"""HTTP API: health, the clock, incidents, changes and metrics.

Anybody on this computer may steer the bank, but no web site that is open in a browser.
Sources:
  Weichselbaum (2020), Protect your resources from web attacks with Fetch Metadata,
      https://web.dev/articles/fetch-metadata
  Jackson et al. (2007), Protecting Browsers from DNS Rebinding Attacks, on servers that check
      the name in the address of a request, https://doi.org/10.1145/1315245.1315298
"""

from __future__ import annotations

import random
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any, get_args

import numpy as np
from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request, Response, status
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

from data_synthesizer.changes import FAMILIES, KINDS, NAMES, Change, Shape
from data_synthesizer.lab import knows_the_day, router
from data_synthesizer.payments import timestamps
from data_synthesizer.publisher import KafkaPublisher, Publisher
from data_synthesizer.rhythm import day_of, day_start
from data_synthesizer.runner import Runner
from data_synthesizer.scenario import Attacks, IncidentKind, Kind, Minutes, ShapeDays, Strength
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import Incident, Simulation

type ChangeNumber = Annotated[int, Path(ge=0)]


class NewIncident(BaseModel):
    kind: IncidentKind
    attacks: Attacks = 40
    minutes: Minutes = 120


class Speed(BaseModel):
    speed: float = Field(gt=0, le=100_000, description="Simulated seconds per second")


class StartedIncident(BaseModel):
    kind: str
    started_at: str
    attacks: int
    minutes: int


class NewChange(BaseModel):
    kind: Kind
    strength: Strength = 1.0
    shape: Shape = "sudden"
    days: ShapeDays = 14
    in_days: int = Field(default=1, ge=1, le=60, description="1: it starts with the next day")
    hidden: bool = Field(default=False, description="`/changes` keeps what it is to itself")


class StartedChange(BaseModel):
    number: int
    hidden: bool
    kind: str | None = Field(description="None if hidden, as everything below")
    strength: float | None = None
    shape: Shape | None = None
    days: int | None = None
    starts_at: str | None = None
    ends_at: str | None = None


class Skip(BaseModel):
    days: int = Field(ge=1, le=60, description="1: to the end of the simulated day")


class Status(BaseModel):
    running: bool
    live: bool = Field(description="False while days are published at full speed")
    live_from: str = Field(description="The simulated time at which the live payments begin")
    waiting: bool = Field(description="Time stands still: the reader group is too far behind")
    simulated_time: str
    day: int = Field(description="Of the simulation, as in /days/{day}")
    speed: float
    payments: int
    fraud: int
    reports: int
    transactions: int
    publish_errors: int
    last_error: str | None
    scenario: str = Field(description="Title of the last one loaded")
    incidents: list[StartedIncident]
    changes: list[StartedChange]


def create_app(settings: Settings | None = None, publisher: Publisher | None = None) -> FastAPI:
    settings = settings or Settings()
    simulation = Simulation(
        seed=settings.seed,
        cards=settings.cards,
        payments_per_day=settings.payments_per_day,
        imitation=settings.imitation,
        fraud_share=settings.fraud_share,
    )
    runner = Runner(simulation, publisher or KafkaPublisher(settings), settings)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if settings.auto_start:
            runner.start()
        yield
        await runner.stop()

    app = FastAPI(title="Payment simulator", version="2.1.0", lifespan=lifespan)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=settings.allowed_hosts.split(","))
    app.include_router(router(runner, settings))
    day_known = [Depends(knows_the_day(runner))]

    @app.middleware("http")
    async def guard(request: Request, answer) -> Response:
        """A browser says from which site a request comes. Other programs say nothing."""
        origin = request.headers.get("Sec-Fetch-Site", "none")
        if request.method not in ("GET", "HEAD") and origin not in ("same-origin", "none"):
            return JSONResponse(
                {"detail": "Another web site may not do that"}, status.HTTP_403_FORBIDDEN
            )
        return await answer(request)

    def current() -> Status:
        totals = runner.totals
        return Status(
            running=runner.running,
            live=runner.live,
            live_from=_text(runner.live_from),
            waiting=runner.waiting,
            simulated_time=_text(runner.time_ms),
            day=day_of(runner.time_ms),
            speed=runner.clock.speed,
            payments=totals.payments,
            fraud=totals.fraud,
            reports=totals.reports,
            transactions=totals.transactions,
            publish_errors=totals.publish_errors,
            last_error=runner.last_error,
            scenario=runner.scenario,
            incidents=[_started(incident) for incident in simulation.incidents],
            changes=known(),
        )

    def known(reveal: bool = False) -> list[StartedChange]:
        return [
            _changed(number, change, reveal) for number, change in enumerate(simulation.changes)
        ]

    def existing(number: int) -> int:
        if number >= len(simulation.changes):
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"There is no change {number}")
        return number

    @app.get("/health")
    async def health(response: Response) -> dict[str, str | None]:
        """503 while Kafka refuses messages."""
        if not runner.healthy:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "ok" if runner.healthy else "failing", "error": runner.last_error}

    @app.get("/status")
    async def read_status() -> Status:
        return current()

    @app.post("/start")
    async def start() -> Status:
        runner.start()
        return current()

    @app.post("/stop")
    async def stop() -> Status:
        """Simulated time stands still until `/start`."""
        await runner.stop()
        return current()

    @app.put("/speed")
    async def change_speed(change: Speed) -> Status:
        """Holds until the process ends. The setting `SPEED` gives the speed at start."""
        runner.clock.change(speed=change.speed)
        return current()

    @app.post("/incidents", status_code=status.HTTP_201_CREATED, dependencies=day_known)
    async def add_incident(incident: NewIncident) -> StartedIncident:
        """Start a burst of attacks, or of malformed messages, at the current simulated time."""
        return _started(runner.add(incident.kind, incident.attacks, incident.minutes))

    @app.post("/skip", dependencies=day_known)
    async def skip(ahead: Skip) -> Status:
        """Publish the next days at full speed, as the ones before the first live day."""
        runner.skip(ahead.days)
        return current()

    @app.get("/changes/kinds")
    async def kinds() -> dict[str, Any]:
        """The changes that the simulation knows, by what they do to a model."""
        return {
            "families": FAMILIES,
            "kinds": [
                {
                    "name": kind.name,
                    "family": kind.family,
                    "title": kind.title,
                    "story": kind.story,
                }
                for kind in KINDS
            ],
            "shapes": get_args(Shape.__value__),
        }

    @app.get("/changes")
    async def changes(
        reveal: Annotated[bool, Query(description="Name the hidden ones too")] = False,
    ) -> list[StartedChange]:
        return known(reveal)

    @app.post("/changes", status_code=status.HTTP_201_CREATED, dependencies=day_known)
    async def start_change(new: NewChange) -> StartedChange:
        """Change the bank from the next day on. Payments already sent stay as they are."""
        start = runner.next_day + new.in_days - 1
        change = Change(new.kind, start, new.strength, new.shape, new.days, hidden=new.hidden)
        return _changed(runner.change(change), change)

    @app.post("/changes/mystery", status_code=status.HTTP_201_CREATED, dependencies=day_known)
    async def start_mystery() -> StartedChange:
        """A change that nobody names. It starts within five days."""
        luck = random.SystemRandom()
        start = runner.next_day + luck.randrange(5)
        change = Change(luck.choice(NAMES), start, luck.choice((0.5, 0.75, 1.0)), hidden=True)
        return _changed(runner.change(change), change)

    @app.post("/calm", dependencies=day_known)
    async def calm() -> Status:
        """From the next day on, no change is in force. Planned ones never start.

        Customers who have joined the bank stay.
        """
        runner.end_changes()
        return current()

    @app.post("/changes/{number}/end", dependencies=day_known)
    async def end_change(number: ChangeNumber) -> StartedChange:
        """The next day is without the change, as after a repair.

        If it lets customers join, no more of them do, and the others stay.
        """
        change = simulation.changes[existing(number)]
        runner.alter(number, end_day=min(runner.next_day, change.end_day or runner.next_day))
        return known()[number]

    @app.post("/changes/{number}/reveal", dependencies=day_known)
    async def reveal_change(number: ChangeNumber) -> StartedChange:
        runner.alter(existing(number), hidden=False)
        return known()[number]

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics() -> str:
        """Prometheus text format."""
        totals = runner.totals
        counters = {
            "simulator_payments_total": totals.payments,
            "simulator_fraud_payments_total": totals.fraud,
            "simulator_fraud_reports_total": totals.reports,
            "simulator_transactions_total": totals.transactions,
            "simulator_publish_errors_total": totals.publish_errors,
        }
        gauges = {
            "simulator_running": int(runner.running),
            "simulator_waiting": int(runner.waiting),
            "simulator_speed": runner.clock.speed,
            "simulator_time_seconds": runner.time_ms / 1000,
        }
        lines = [f"# TYPE {name} counter\n{name} {value}" for name, value in counters.items()]
        lines += [f"# TYPE {name} gauge\n{name} {value}" for name, value in gauges.items()]
        return "\n".join(lines) + "\n"

    return app


def _started(incident: Incident) -> StartedIncident:
    return StartedIncident(
        kind=incident.kind,
        started_at=_text(incident.start_ms),
        attacks=incident.attacks,
        minutes=incident.minutes,
    )


def _changed(number: int, change: Change, reveal: bool = False) -> StartedChange:
    if change.hidden and not reveal:
        return StartedChange(number=number, hidden=True, kind=None)
    return StartedChange(
        number=number,
        hidden=change.hidden,
        kind=change.kind,
        strength=change.strength,
        shape=change.shape,
        days=change.days,
        starts_at=_text(day_start(change.start_day)),
        ends_at=None if change.end_day is None else _text(day_start(change.end_day)),
    )


def _text(time_ms: int) -> str:
    return timestamps(np.array([time_ms]))[0]
