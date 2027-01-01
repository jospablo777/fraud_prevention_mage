"""The web app: its pages, and the few addresses from which they get their data."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated, Any

import httpx2
from fastapi import FastAPI, HTTPException, Query, Request, Response, status

from model_watch.settings import Settings
from model_watch.store import Store
from model_watch.truth import Truth
from web_kit.serve import add_pages, if_changed

WEB = Path(__file__).with_name("web")
PAGES = ("", "data", "inputs", "score", "fraud", "bank", "changes", "lessons", "cardholder")

# The requests to the simulator that a page may make, by the first part of their address.
LAB = {
    "GET": {"status", "world", "changes", "scenarios", "scenario", "cardholders", "days"},
    "POST": {
        "start",
        "stop",
        "skip",
        "calm",
        "changes",
        "incidents",
        "preview",
        "scenario",
        "scenarios",
    },
    "PUT": {"speed"},
}

# The report of Evidently is one large script. In a sandbox it can reach nothing of this app.
REPORT_HEADERS = {
    "Content-Encoding": "gzip",
    "Content-Security-Policy": "sandbox allow-scripts allow-popups; default-src 'none';"
    " script-src 'unsafe-inline' 'unsafe-eval'; style-src 'unsafe-inline';"
    " img-src data: blob:; font-src data:",
}
REPORT_SECONDS = 120
# They look for work every minute. `report_day` runs on request and answers to whoever asked.
SCHEDULED = ("set_reference", "judge_days", "watch_hours")
# Docker needs longer than this to say that a stopped container has no address.
CONNECT_SECONDS = 2


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()
    store = Store(settings)
    service = httpx2.AsyncClient(
        base_url=settings.monitoring_url,
        headers={"Authorization": f"Bearer {settings.monitoring_token}"},
        timeout=httpx2.Timeout(5, connect=CONNECT_SECONDS),
    )
    simulator = httpx2.AsyncClient(
        base_url=settings.simulator_url, timeout=httpx2.Timeout(60, connect=CONNECT_SECONDS)
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        store.pool.open()
        yield
        store.pool.close()
        await service.aclose()
        await simulator.aclose()

    app = FastAPI(title="Model watch", version="2.1.0", lifespan=lifespan)
    app.state.store = store

    @app.get("/api/monitor")
    def monitor(request: Request) -> Response:
        """All days with their verdicts and measurements."""
        return if_changed(request, store.monitor())

    @app.get("/api/days/{day}")
    def details(request: Request, day: date) -> Response:
        return if_changed(request, store.details(day))

    @app.get("/api/hours")
    def hours(request: Request, days: Annotated[int, Query(ge=1, le=60)] = 10) -> Response:
        return if_changed(request, store.hours(days))

    @app.get("/api/service")
    async def watcher() -> dict[str, Any]:
        """Whether the monitoring itself works. A silent monitor looks like a healthy model."""
        try:
            last = await asyncio.gather(*map(last_run, SCHEDULED))
        except httpx2.HTTPError as error:
            return {"reachable": False, "error": str(error) or type(error).__name__}
        pipelines = dict(zip(SCHEDULED, last, strict=True))
        return {"reachable": True, "now": datetime.now(UTC), "pipelines": pipelines}

    async def last_run(pipeline: str) -> dict[str, Any] | None:
        """The latest finished run. The service lists the newest first."""
        answer = await service.get("/v1/runs", params={"pipeline": pipeline, "limit": 5})
        answer.raise_for_status()
        content = answer.json()
        runs = content.get("runs", content) if isinstance(content, dict) else content
        over = (run for run in runs if run.get("status") in ("completed", "failed"))
        names = ("status", "started_at", "duration_ms", "error")
        return next(({name: run.get(name) for name in names} for run in over), None)

    @app.head("/api/reports/{day}", include_in_schema=False)
    @app.get("/api/reports/{day}")
    def report(day: date) -> Response:
        """The full report of Evidently on a day, if somebody asked for it."""
        page = store.report(day)
        if page is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, f"There is no report on {day}")
        return Response(page, media_type="text/html", headers=REPORT_HEADERS)

    @app.post("/api/reports/{day}", status_code=status.HTTP_201_CREATED)
    async def make_report(day: date) -> dict[str, str]:
        """Runs the pipeline `report_day` and waits for it."""
        try:
            answer = await service.post(
                "/v1/pipelines/report_day/runs",
                params={"wait": REPORT_SECONDS},
                json={"variables": {"day": day.isoformat()}},
                timeout=REPORT_SECONDS + 5,
            )
            run = answer.json()
        except (httpx2.HTTPError, ValueError) as error:
            raise HTTPException(
                status.HTTP_502_BAD_GATEWAY, "The monitoring service does not answer"
            ) from error
        if run.get("status") != "completed":
            reason = run.get("error") or f"its state is {run.get('status', answer.status_code)}"
            raise HTTPException(status.HTTP_502_BAD_GATEWAY, f"No report was made: {reason}")
        return {"report": f"/api/reports/{day}"}

    if settings.simulator_url:

        @app.api_route("/api/lab/{path:path}", methods=list(LAB))
        async def lab(request: Request, path: str) -> Response:
            """Passes a request on to the simulated bank."""
            if path.split("/")[0] not in LAB[request.method]:
                raise HTTPException(status.HTTP_404_NOT_FOUND, "No such address")
            try:
                answer = await simulator.request(
                    request.method,
                    f"/{path}",
                    params=request.query_params,
                    content=await request.body(),
                    headers={"Content-Type": request.headers.get("Content-Type", "")},
                )
            except httpx2.HTTPError as error:
                raise HTTPException(
                    status.HTTP_502_BAD_GATEWAY, "The simulated bank does not answer"
                ) from error
            return Response(
                answer.content, answer.status_code, media_type=answer.headers.get("Content-Type")
            )

        truth = Truth(simulator, store)

        @app.get("/api/truth")
        async def thefts(
            request: Request, days: Annotated[int, Query(ge=1, le=60)] = 30
        ) -> Response:
            """What became of every theft. The pages of the monitor never ask for it."""
            try:
                return if_changed(request, await truth.last(days))
            except httpx2.HTTPError as error:
                raise HTTPException(
                    status.HTTP_502_BAD_GATEWAY, "The simulated bank does not answer"
                ) from error

    facts = {
        "lab": bool(settings.simulator_url),
        "dashboard_port": settings.dashboard_port,
        "desk_port": settings.desk_port,
    }
    add_pages(app, settings, WEB, PAGES, facts)
    return app
