"""A PostgreSQL with the results of a real monitoring service, and a bank to simulate.

`example.json.gz` holds the tables of a bank whose fraudsters begin to copy the habits of the
cardholders on 2 March 2026: 14 days of the test and 20 days after them.
"""

import ast
import gzip
import json
import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import ClassVar

import httpx2
import psycopg
import pytest
import uvicorn
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.types.json import Jsonb

from data_synthesizer.api import create_app as create_simulator
from data_synthesizer.settings import Settings as SimulatorSettings
from model_watch.app import create_app
from model_watch.settings import Settings

REPOSITORY = Path(__file__).resolve().parents[2]
DAYS = range(42, 76)  # of the simulation, from 16 February to 21 March 2026
FOUND_BY = {"stolen_number": "model", "card_testing": "card_testing"}
SERVER = {
    "host": "127.0.0.1",
    "port": int(os.environ.get("TEST_POSTGRES_PORT", 0)),
    "user": "fraud",
    "password": "local-only",
}


def tables() -> str:
    """The definitions of the tables. The pipelines own them, and import more than a test needs."""
    module = ast.parse((REPOSITORY / "fraud_prevention_pipeline" / "monitoring.py").read_text())
    [found] = [
        node.value
        for node in module.body
        if isinstance(node, ast.Assign) and node.targets[0].id == "TABLES"
    ]
    return ast.literal_eval(found)


@contextmanager
def new_database(purpose: str) -> Iterator[str]:
    """Named after the process, so that two runs do not meet."""
    if not SERVER["port"]:
        pytest.skip("TEST_POSTGRES_PORT names no server")
    name = f"model_watch_{purpose}_{os.getpid()}"
    with psycopg.connect(dbname="postgres", autocommit=True, **SERVER) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        yield name
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture(scope="session")
def example() -> Iterator[str]:
    """The name of a database with the example."""
    content = json.loads(gzip.decompress(Path(__file__).with_name("example.json.gz").read_bytes()))
    with new_database("example") as name:
        with psycopg.connect(dbname=name, **SERVER) as connection:
            connection.execute((REPOSITORY / "infra" / "postgres" / "schema.sql").read_text())
            connection.execute(tables())
            for table, rows in content.items():
                place = sql.Identifier("monitoring", table)
                insert = "INSERT INTO {} SELECT * FROM jsonb_populate_recordset(NULL::{}, %s)"
                connection.execute(sql.SQL(insert).format(place, place), [Jsonb(rows)])
        yield name


@pytest.fixture
def empty() -> Iterator[str]:
    """The name of a database in which the monitoring never ran."""
    with new_database("empty") as name:
        yield name


class Service(BaseHTTPRequestHandler):
    """Answers like the monitoring service of MageML, with what a test put into `answers`."""

    answers: ClassVar[dict[str, tuple[int, object]]] = {}
    asked: ClassVar[list[tuple[str, str, bytes, str | None]]] = []
    url: ClassVar[str]

    def _answer(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.asked.append((self.command, self.path, body, self.headers["Authorization"]))
        code, content = self.answers.get(self.path.split("?")[0], (404, {}))
        text = json.dumps(content).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(text)))
        self.end_headers()
        self.wfile.write(text)

    do_GET = do_POST = _answer

    def log_message(self, *args) -> None: ...


@pytest.fixture
def service() -> Iterator[type[Service]]:
    Service.answers, Service.asked = {}, []
    server = ThreadingHTTPServer(("127.0.0.1", 0), Service)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    Service.url = f"http://127.0.0.1:{server.server_port}"
    yield Service
    server.shutdown()


class Server(uvicorn.Server):
    """A web server in a thread, on a free port."""

    def __init__(self, app) -> None:
        super().__init__(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning"))
        self.thread = threading.Thread(target=self.run, daemon=True)

    def __enter__(self) -> str:
        self.thread.start()
        while not self.started:
            assert self.thread.is_alive(), "The server did not start"
        return f"http://127.0.0.1:{self.servers[0].sockets[0].getsockname()[1]}"

    def __exit__(self, *_) -> None:
        self.should_exit = True
        self.thread.join()


@pytest.fixture(scope="session")
def bank() -> Iterator[str]:
    """The address of a simulated bank whose time stands still. It needs no Kafka for that."""
    settings = SimulatorSettings(
        auto_start=False, cards=3_000, scenarios_folder=REPOSITORY / "scenarios"
    )
    with Server(create_simulator(settings)) as url:
        yield url


@pytest.fixture(scope="session")
def thefts(bank: str) -> list[dict[str, object]]:
    """The fraudulent payments of the simulated bank on the days of the example."""
    wanted = {"only_fraud": True, "limit": 10_000}
    days = [httpx2.get(f"{bank}/days/{day}", params=wanted).json() for day in DAYS]
    return [payment for day in days for payment in day["sample"]]


@pytest.fixture(scope="session")
def watched(example: str, thefts: list[dict[str, object]]) -> str:
    """The example with alerts and reports for the thefts of the simulated bank.

    The scorecard finds one scheme, the rule for bots another one, and nobody the others. Only
    the thefts that the scorecard finds are reported.
    """
    invented = {"fraud_probability": 0.9, "expected_loss": 9, "reasons": "", "evidence": {}}
    alerts = [
        payment
        | invented
        | {"alert_id": payment["payment_id"], "detector": FOUND_BY[payment["scheme"]]}
        | {"model_version": "2.0.0"}
        for payment in thefts
        if payment["scheme"] in FOUND_BY
    ]
    with psycopg.connect(dbname=example, **SERVER) as connection:
        connection.execute(
            "INSERT INTO alerts SELECT * FROM jsonb_populate_recordset(NULL::alerts, %s)",
            [Jsonb(alerts)],
        )
        connection.execute(
            "INSERT INTO fraud_reports SELECT payment_id, card_id, amount, event_time"
            " FROM alerts WHERE detector = 'model'"
        )
    return example


def settings_for(database: str, **others) -> Settings:
    return Settings(
        postgres_host=SERVER["host"],
        postgres_port=SERVER["port"] or 1,
        postgres_db=database,
        postgres_user=SERVER["user"],
        postgres_password=SERVER["password"],
        **others,
    )


@pytest.fixture
def client(watched: str, bank: str, service: type[Service]) -> Iterator[TestClient]:
    app = create_app(settings_for(watched, simulator_url=bank, monitoring_url=service.url))
    with TestClient(app) as opened:
        yield opened


@pytest.fixture(scope="session")
def site(watched: str, bank: str) -> Iterator[str]:
    """The address of the whole app, for a browser."""
    with Server(create_app(settings_for(watched, simulator_url=bank))) as url:
        yield url
