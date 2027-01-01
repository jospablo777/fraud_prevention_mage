"""What the tests of both web apps share: a database, a server and a browser.

TEST_POSTGRES_PORT names a PostgreSQL on this computer. Chromium comes from
`uv run playwright install --only-shell chromium`, and TEST_BROWSER can name another one.
"""

from __future__ import annotations

import ast
import os
import re
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psycopg
import pytest
import uvicorn
from axe_playwright_python.sync_playwright import Axe
from playwright.sync_api import Browser, Error, Page, expect, sync_playwright
from psycopg import sql
from psycopg.types.json import Jsonb

REPOSITORY = Path(__file__).resolve().parents[1]
SERVER = {
    "host": "127.0.0.1",
    "port": int(os.environ.get("TEST_POSTGRES_PORT", 0)),
    "user": "fraud",
    "password": "local-only",
}
SCREENS = {
    "light": {"viewport": {"width": 1440, "height": 900}, "color_scheme": "light"},
    "dark": {"viewport": {"width": 1440, "height": 900}, "color_scheme": "dark"},
    "phone": {"viewport": {"width": 390, "height": 844}, "color_scheme": "light"},
}
# WCAG 2.2 AA: names for all controls, contrast of all texts, a sound structure.
WCAG = ["wcag2a", "wcag2aa", "wcag21aa", "wcag22aa"]

type OpenPage = Callable[..., Page]


# --- Database ---


@contextmanager
def new_database(purpose: str, template: str = "template1") -> Iterator[str]:
    """The name of a new database. It has the number of the process, so that two runs never meet."""
    if not SERVER["port"]:
        pytest.skip("TEST_POSTGRES_PORT names no server")
    name = f"{purpose}_{os.getpid()}"
    names = {"new": sql.Identifier(name), "old": sql.Identifier(template)}
    with psycopg.connect(dbname="postgres", autocommit=True, **SERVER) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {new} TEMPLATE {old}").format(**names))
        yield name
        admin.execute(sql.SQL("DROP DATABASE {new} WITH (FORCE)").format(**names))


def connect(database: str) -> psycopg.Connection:
    return psycopg.connect(dbname=database, **SERVER)


def definitions(*modules: str) -> str:
    """The tables of the system and those of some modules of the pipelines.

    The modules import more than a web app has, so this only reads their text.
    """
    parts = [(REPOSITORY / "infra/postgres/schema.sql").read_text()]
    for name in modules:
        module = ast.parse((REPOSITORY / f"fraud_prevention_pipeline/{name}.py").read_text())
        parts += [
            ast.literal_eval(node.value)
            for node in module.body
            if isinstance(node, ast.Assign) and node.targets[0].id == "TABLES"
        ]
    return "\n".join(parts)


def fill(connection: psycopg.Connection, content: Mapping[str, list[dict[str, Any]]]) -> None:
    """Rows from a file, by the name of their table. Columns that they lack get their default."""
    for table, rows in content.items():
        if not rows:
            continue
        names = {
            "table": sql.Identifier(*table.split(".")),
            "columns": sql.SQL(", ").join(map(sql.Identifier, rows[0])),
        }
        insert = (
            "INSERT INTO {table} ({columns})"
            " SELECT {columns} FROM jsonb_populate_recordset(NULL::{table}, %s)"
        )
        connection.execute(sql.SQL(insert).format(**names), [Jsonb(rows)])


# --- Server ---


class Server(uvicorn.Server):
    """A web server in a thread, on a free port. `with` gives its address."""

    def __init__(self, app: Any) -> None:
        super().__init__(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning"))
        self.thread = threading.Thread(target=self.run, daemon=True)

    def __enter__(self) -> str:
        self.thread.start()
        while not self.started:
            assert self.thread.is_alive(), "The server did not start"
        return f"http://127.0.0.1:{self.servers[0].sockets[0].getsockname()[1]}"

    def __exit__(self, *_: object) -> None:
        self.should_exit = True
        self.thread.join()


# --- Browser ---


@contextmanager
def chromium() -> Iterator[Browser]:
    with sync_playwright() as playwright:
        try:
            opened = playwright.chromium.launch(executable_path=os.environ.get("TEST_BROWSER"))
        except Error:
            if "CI" in os.environ:
                raise
            pytest.skip("There is no browser: uv run playwright install --only-shell chromium")
        yield opened
        opened.close()


@contextmanager
def visitor(
    browser: Browser, site: str, *, refused: Sequence[int] = (), is_cut: bool = False
) -> Iterator[OpenPage]:
    """A function that opens pages. At the end none of them may have reported an error.

    `refused` are the codes of answers that a test provokes, and `is_cut` says that it cuts the
    connection.
    """
    contexts, errors = [], []

    def go(path: str, screen: str = "light") -> Page:
        context = browser.new_context(**SCREENS[screen], base_url=site)
        contexts.append(context)
        page = context.new_page()
        page.on("pageerror", lambda error: errors.append(f"{path}: {error}"))
        page.on(
            "console",
            lambda message: message.type == "error" and errors.append(f"{path}: {message.text}"),
        )
        page.goto(path)
        expect(page.locator("h1").first).to_be_visible()
        expect(page.locator(".waiting")).to_have_count(0)
        return page

    yield go
    for context in contexts:
        context.close()
    provoked = [f"status of {code}" for code in refused] + ["ERR_INTERNET_DISCONNECTED"] * is_cut
    found = [one for one in errors if not any(text in one for text in provoked)]
    assert not found, "\n".join(found)


def problems(page: Page) -> list[str]:
    """What keeps people from reading a page: one that is too wide, or breaks a rule of WCAG."""
    page.wait_for_load_state("networkidle")
    # Further down, a head that stays at the top covers a part of some buttons.
    page.evaluate("scrollTo(0, 0)")
    wider = "document.documentElement.scrollWidth - document.documentElement.clientWidth"
    found = Axe().run(page, options={"runOnly": WCAG}).response["violations"]
    return ["The page is wider than the screen"] * (page.evaluate(wider) > 0) + [
        f"{one['id']}: {node['target']} {node['failureSummary']}"
        for one in found
        for node in one["nodes"][:3]
    ]


def charts_without_numbers(page: Page) -> list[str]:
    """The titles of the charts that have no table, or one with a missing value."""
    page.wait_for_load_state("networkidle")
    figures, found = page.locator(".figure"), []
    for place in range(figures.count()):
        figure = figures.nth(place)
        if not figure.locator(".plot, .map, .pairs").count():
            continue
        title = figure.locator("h3").inner_text()
        button = figure.get_by_role("button", name="Show the numbers")
        if not button.count():
            found.append(title)
            continue
        button.click()
        is_broken = re.search("NaN|undefined|null", figure.inner_text())
        if is_broken or figure.locator("tbody tr").count() < 2:
            found.append(title)
    return found
