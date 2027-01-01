"""A PostgreSQL with the results of a real monitoring service, and a bank to simulate.

`example.json.gz` holds the tables of a bank whose fraudsters begin to copy the habits of the
cardholders on 2 March 2026: 14 days of the test and 20 days after them.
"""

import gzip
import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import ClassVar

import httpx2
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb

from data_synthesizer.api import create_app as create_simulator
from data_synthesizer.settings import Settings as SimulatorSettings
from model_watch.app import create_app
from model_watch.settings import Settings
from web_kit.testing import REPOSITORY, SERVER, Server, connect, definitions, fill, new_database

DAYS = range(42, 76)  # of the simulation, from 16 February to 21 March 2026
FOUND_BY = {"stolen_number": "model", "card_testing": "card_testing"}


@pytest.fixture(scope="session")
def example() -> Iterator[str]:
    """The name of a database with the example."""
    content = json.loads(gzip.decompress(Path(__file__).with_name("example.json.gz").read_bytes()))
    with new_database("watch_example") as name:
        with connect(name) as connection:
            connection.execute(definitions("monitoring"))
            fill(connection, {f"monitoring.{table}": rows for table, rows in content.items()})
        yield name


@pytest.fixture
def empty() -> Iterator[str]:
    """The name of a database in which the monitoring never ran."""
    with new_database("watch_empty") as name:
        yield name


class Service(BaseHTTPRequestHandler):
    """Answers like the monitoring service of MageML, with what a test put into `answers`."""

    answers: ClassVar[dict[str, tuple[int, object]]] = {}
    asked: ClassVar[list[tuple[str, str, bytes, str | None]]] = []
    url: ClassVar[str]

    def _answer(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.asked.append((self.command, self.path, body, self.headers["Authorization"]))
        default = self.answers.get(self.path.split("?")[0], (404, {}))
        code, content = self.answers.get(self.path, default)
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
    with connect(example) as connection:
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
        allowed_hosts="127.0.0.1,testserver",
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
def new_site(bank: str) -> Iterator[str]:
    """The address of the app in the first minute, when the monitoring has not run yet."""
    with new_database("watch_new_site") as name:
        with connect(name) as connection:
            connection.execute(definitions())
        with Server(create_app(settings_for(name, simulator_url=bank))) as url:
            yield url


@pytest.fixture(scope="session")
def site(watched: str, bank: str) -> Iterator[str]:
    """The address of the whole app, for a browser."""
    with Server(create_app(settings_for(watched, simulator_url=bank))) as url:
        yield url
