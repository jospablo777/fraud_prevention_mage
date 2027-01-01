"""The part of a web app's server that is the same in both apps.

An app adds its own addresses and then calls `add_pages`.

Sources:
  Weichselbaum (2020), Protect your resources from web attacks with Fetch Metadata,
      https://web.dev/articles/fetch-metadata
  W3C, Content Security Policy Level 3, https://www.w3.org/TR/CSP3/
  RFC 9110, HTTP Semantics, section 13.1.2, an answer without content if nothing is new,
      https://www.rfc-editor.org/rfc/rfc9110.html#name-if-none-match
  Jackson et al. (2007), Protecting Browsers from DNS Rebinding Attacks, on servers that check
      the name in the address of a request, https://doi.org/10.1145/1315245.1315298
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import psycopg
from fastapi import FastAPI, Request, Response, status
from fastapi.encoders import jsonable_encoder
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic_settings import BaseSettings, SettingsConfigDict
from starlette.middleware.trustedhost import TrustedHostMiddleware

KIT = Path(__file__).with_name("kit")
HEADERS = {
    "Content-Security-Policy": "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
}


class AppSettings(BaseSettings):
    """Configuration, read from environment variables of the same name in upper case."""

    model_config = SettingsConfigDict(env_ignore_empty=True)

    # The pages have no login, so only this computer should reach them. The images set 0.0.0.0,
    # and compose.yaml publishes their ports on 127.0.0.1. MITRE, CWE-1327: Binding to an
    # Unrestricted IP Address, https://cwe.mitre.org/data/definitions/1327.html
    host: str = "127.0.0.1"
    allowed_hosts: str = "127.0.0.1,localhost"  # names of this server, with commas
    postgres_host: str = "127.0.0.1"
    postgres_port: int = 5432
    postgres_db: str = "fraud"
    postgres_user: str = "fraud"
    postgres_password: str = "local-only"


def connections(settings: AppSettings, *, read_only: bool) -> ConnectionPool:
    """Up to four connections to PostgreSQL whose rows are dictionaries. Closed at first."""
    return ConnectionPool(
        kwargs={
            "host": settings.postgres_host,
            "port": settings.postgres_port,
            "dbname": settings.postgres_db,
            "user": settings.postgres_user,
            "password": settings.postgres_password,
            "options": "-c timezone=UTC -c statement_timeout=10000"
            f" -c default_transaction_read_only={'on' if read_only else 'off'}",
            "row_factory": dict_row,
        },
        min_size=1,
        max_size=4,
        timeout=5,
        check=ConnectionPool.check_connection,
        open=False,
    )


def if_changed(request: Request, content: Any) -> Response:
    """The pages ask every few seconds. Without news, the answer is a line."""
    body = json.dumps(jsonable_encoder(content), separators=(",", ":"), allow_nan=False).encode()
    tag = f'"{hashlib.blake2b(body, digest_size=12).hexdigest()}"'
    headers = {"ETag": tag, "Cache-Control": "no-cache"}
    asked = request.headers.get("If-None-Match", "").removeprefix("W/")
    if asked == tag:
        return Response(status_code=status.HTTP_304_NOT_MODIFIED, headers=headers)
    return Response(body, media_type="application/json", headers=headers)


def add_pages(
    app: FastAPI,
    settings: AppSettings,
    web: Path,
    pages: Sequence[str],
    facts: Mapping[str, Any],
) -> None:
    """Serves the folder `web`, whose index.html is every page, and protects all addresses.

    The scripts of a page find `facts` in an element with the name `settings`. Files match
    every address that is still free, so the app must have added its own ones before.
    """
    app.add_middleware(GZipMiddleware, minimum_size=2000, compresslevel=5)
    # A web site can point its own name to this computer. Its page would then count as one of
    # this app, and could read everything.
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=settings.allowed_hosts.split(","))

    @app.middleware("http")
    async def guard(request: Request, answer) -> Response:
        """Another web site that is open in the same browser cannot change anything here."""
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

    page = _first_page(web, facts)
    for name in pages:
        app.add_api_route(
            f"/{name}", lambda: HTMLResponse(page), methods=["GET"], include_in_schema=False
        )
    app.mount("/kit", StaticFiles(directory=KIT))
    app.mount("/", StaticFiles(directory=web))


def _first_page(web: Path, facts: Mapping[str, Any]) -> str:
    """index.html with the facts of the app, and with all scripts named at once.

    A browser finds the scripts of a page one import after the other. A list in the page lets
    it load them side by side.
    """
    scripts = [
        f"{address}{path.relative_to(folder)}"
        for address, folder in {"/kit/": KIT, "/": web}.items()
        for path in sorted(folder.rglob("*.js"))
    ]
    links = "\n".join(f'    <link rel="modulepreload" href="{script}">' for script in scripts)
    # In HTML, "</script>" ends the element even inside a text.
    settings = json.dumps(facts, ensure_ascii=False).replace("</", "<\\/")
    return (
        (web / "index.html")
        .read_text()
        .replace("<!-- scripts -->", links.strip())
        .replace("{}", settings, 1)
    )
