"""HTTP API: health, the clock, incidents, a look at a simulated day, and metrics."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any, Literal

import numpy as np
from fastapi import FastAPI, Path, Query, Response, status
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from data_synthesizer.attacks import SCHEMES
from data_synthesizer.payments import GENUINE, timestamps
from data_synthesizer.publisher import KafkaPublisher, Publisher
from data_synthesizer.rhythm import day_of
from data_synthesizer.runner import Runner
from data_synthesizer.settings import Settings
from data_synthesizer.simulation import Incident, Simulation


class NewIncident(BaseModel):
    kind: Literal["testing_campaign", "number_leak", "remote_access", "malformed"]
    attacks: int = Field(default=40, ge=1, le=2_000, description="Messages, for `malformed`")
    minutes: int = Field(default=120, ge=1, le=1_440, description="Of simulated time")


class Speed(BaseModel):
    speed: float = Field(gt=0, le=100_000, description="Simulated seconds per second")


class StartedIncident(BaseModel):
    kind: str
    started_at: str
    attacks: int
    minutes: int


class Status(BaseModel):
    running: bool
    live: bool = Field(description="False while the days before the live ones are published")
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
    incidents: list[StartedIncident]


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

    app = FastAPI(title="Payment simulator", version="2.0.0", lifespan=lifespan)

    def current() -> Status:
        totals = runner.totals
        return Status(
            running=runner.running,
            live=runner.live,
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
            incidents=[_started(incident) for incident in simulation.incidents],
        )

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

    @app.post("/incidents", status_code=status.HTTP_201_CREATED)
    async def add_incident(incident: NewIncident) -> StartedIncident:
        """Start a burst of attacks, or of malformed messages, at the current simulated time."""
        return _started(runner.add(incident.kind, incident.attacks, incident.minutes))

    @app.get("/schemes")
    async def schemes() -> list[dict[str, str]]:
        """The kinds of fraud that the simulation knows."""
        return [{"name": scheme.name, "story": scheme.story} for scheme in SCHEMES]

    @app.get("/days/{day}")
    def look_at_day(
        day: Annotated[int, Path(ge=0, le=10_000)],
        limit: Annotated[int, Query(ge=0, le=10_000)] = 20,
        only_fraud: bool = False,
    ) -> dict[str, Any]:
        """A simulated day with the truth that no message carries: the scheme of each payment."""
        payments = simulation.payments(day)
        rows = (payments[payments.is_fraud] if only_fraud else payments)[:limit]
        names = np.array([scheme.name for scheme in SCHEMES] + ["genuine"])
        schemes, counts = np.unique(names[payments.scheme], return_counts=True)
        return {
            "payments": len(payments),
            "schemes": dict(zip(schemes.tolist(), counts.tolist(), strict=True)),
            "sample": [
                message | {"scheme": None if scheme == GENUINE else SCHEMES[scheme].name}
                for message, scheme in zip(
                    rows.messages(simulation.world), rows.scheme.tolist(), strict=True
                )
            ],
        }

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


def _text(time_ms: int) -> str:
    return timestamps(np.array([time_ms]))[0]
