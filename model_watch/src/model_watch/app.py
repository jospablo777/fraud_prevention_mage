"""The web app: its pages, and the few addresses from which they get their data."""

from __future__ import annotations

import hashlib
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated, Any

import httpx2
import psycopg
from fastapi import FastAPI, HTTPException, Query, Request, Response, status
from fastapi.encoders import jsonable_encoder
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from psycopg_pool import PoolTimeout

from model_watch.settings import Settings
from model_watch.store import Store
from model_watch.truth import Truth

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

HEADERS = {
    "Content-Security-Policy": "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
}
# The report of Evidently is one large script. In a sandbox it can reach nothing of this app.
REPORT_HEADERS = {
    "Content-Encoding": "gzip",
    "Content-Security-Policy": "sandbox allow-scripts allow-popups; default-src 'none';"
    " script-src 'unsafe-inline' 'unsafe-eval'; style-src 'unsafe-inline';"
    " img-src data: blob:; font-src data:",
}
REPORT_SECONDS = 120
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
    app.add_middleware(GZipMiddleware, minimum_size=2000, compresslevel=5)

    @app.middleware("http")
    async def guard(request: Request, answer) -> Response:
        """Another web site that is open in the same browser cannot change anything here.

        Weichselbaum, Protect your resources from web attacks with Fetch Metadata,
        https://web.dev/articles/fetch-metadata
        """
        origin = request.headers.get("Sec-Fetch-Site", "none")
        if request.method not in ("GET", "HEAD") and origin not in ("same-origin", "none"):
            return JSONResponse({"detail": "Only this app may do that"}, status.HTTP_403_FORBIDDEN)
        response = await answer(request)
        for name, value in HEADERS.items():
            response.headers.setdefault(name, value)
        if not request.url.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-cache"  # asks for a newer file each time
        return response

    @app.exception_handler(psycopg.OperationalError)
    @app.exception_handler(PoolTimeout)
    async def without_database(_: Request, __: Exception) -> JSONResponse:
        return JSONResponse(
            {"detail": "PostgreSQL does not answer"}, status.HTTP_503_SERVICE_UNAVAILABLE
        )

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/monitor")
    def monitor(request: Request) -> Response:
        """All days with their verdicts and measurements."""
        return _if_changed(request, store.monitor())

    @app.get("/api/days/{day}")
    def details(request: Request, day: date) -> Response:
        return _if_changed(request, store.details(day))

    @app.get("/api/hours")
    def hours(request: Request, days: Annotated[int, Query(ge=1, le=60)] = 10) -> Response:
        return _if_changed(request, store.hours(days))

    @app.get("/api/service")
    async def watcher() -> dict[str, Any]:
        """Whether the monitoring itself works. A silent monitor looks like a healthy model."""
        try:
            answer = await service.get("/v1/runs", params={"limit": 60})
            answer.raise_for_status()
        except httpx2.HTTPError as error:
            return {"reachable": False, "error": str(error) or type(error).__name__}
        content = answer.json()
        runs = content.get("runs", content) if isinstance(content, dict) else content
        return {"reachable": True, "now": datetime.now(UTC), "pipelines": _last_runs(runs)}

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
                return _if_changed(request, await truth.last(days))
            except httpx2.HTTPError as error:
                raise HTTPException(
                    status.HTTP_502_BAD_GATEWAY, "The simulated bank does not answer"
                ) from error

    page = _first_page(settings)
    for name in PAGES:
        app.add_api_route(
            f"/{name}", lambda: HTMLResponse(page), methods=["GET"], include_in_schema=False
        )
    app.mount("/kit", StaticFiles(directory=settings.kit_folder))
    app.mount("/", StaticFiles(directory=WEB))
    return app


def _if_changed(request: Request, content: dict[str, Any]) -> Response:
    """The pages ask every few seconds. Without news, the answer is a line.

    RFC 9110, section 13.1.2, https://www.rfc-editor.org/rfc/rfc9110.html#name-if-none-match
    """
    body = json.dumps(jsonable_encoder(content), separators=(",", ":"), allow_nan=False).encode()
    tag = f'"{hashlib.blake2b(body, digest_size=12).hexdigest()}"'
    headers = {"ETag": tag, "Cache-Control": "no-cache"}
    asked = request.headers.get("If-None-Match", "").removeprefix("W/")
    if asked == tag:
        return Response(status_code=status.HTTP_304_NOT_MODIFIED, headers=headers)
    return Response(body, media_type="application/json", headers=headers)


def _last_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    """The latest finished run of each pipeline. The service lists the newest first."""
    last: dict[str, Any] = {}
    for run in runs:
        if run.get("status") in ("completed", "failed"):
            last.setdefault(
                run["pipeline"],
                {name: run.get(name) for name in ("status", "started_at", "duration_ms", "error")},
            )
    return last


def _first_page(settings: Settings) -> str:
    """index.html with the settings of the app, and with all scripts named at once.

    A browser finds the scripts of a page one import after the other. A list in the page lets
    it load them side by side.
    """
    folders = {"/kit/": settings.kit_folder, "/": WEB}
    scripts = [
        f"{address}{path.relative_to(folder)}"
        for address, folder in folders.items()
        for path in sorted(folder.rglob("*.js"))
    ]
    links = "\n".join(f'    <link rel="modulepreload" href="{script}">' for script in scripts)
    facts = {"lab": bool(settings.simulator_url), "dashboard_port": settings.dashboard_port}
    return (
        (WEB / "index.html")
        .read_text()
        .replace("<!-- scripts -->", links.strip())
        .replace("{}", json.dumps(facts), 1)
    )
