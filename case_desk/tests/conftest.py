"""A PostgreSQL and a lake with the cases of a simulated bank on 2 March 2026.

`benchmarks/cases.py --example` makes both files. The pipelines of the case analysis wrote
what `example.json.gz` holds: 25 open cases, the closed ones that they resemble, and what the
pages say about many payments. `example.parquet` has the payments of their cards and devices.
"""

from __future__ import annotations

import gzip
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import pytest
from deltalake import write_deltalake
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb

from case_desk.app import create_app
from case_desk.settings import Settings
from fraud_prevention_pipeline.features import FEATURES
from web_kit.testing import SERVER, Server, connect, definitions, fill, new_database

HERE = Path(__file__).parent
PAYMENTS = f"'{HERE / 'example.parquet'}'"


def settings_for(database: str, lake: Path) -> Settings:
    return Settings(
        allowed_hosts="127.0.0.1,testserver",
        postgres_host=SERVER["host"],
        postgres_port=SERVER["port"] or 1,
        postgres_db=database,
        postgres_user=SERVER["user"],
        postgres_password=SERVER["password"],
        lake_root=lake,
    )


@pytest.fixture(scope="session")
def content() -> dict[str, list[dict[str, Any]]]:
    """The rows of the example by the name of their table."""
    return json.loads(gzip.decompress((HERE / "example.json.gz").read_bytes()))


@pytest.fixture(scope="session")
def alerts(content) -> dict[str, dict[str, Any]]:
    """The alerts of the scorecard by their payment."""
    return {one["payment_id"]: one for one in content["alerts"] if one["detector"] == "model"}


@pytest.fixture(scope="session")
def lake(tmp_path_factory) -> Path:
    """The folder with the scored payments, in a Delta table as the streams write it."""
    duckdb.sql("INSTALL delta")
    root = tmp_path_factory.mktemp("lake")
    payments = duckdb.sql(f"FROM {PAYMENTS}")
    write_deltalake(root / "scored_payments", payments, partition_by=["event_date"])
    return root


@pytest.fixture(scope="session")
def example(content) -> Iterator[str]:
    """The name of a database with the example. Tests copy it, because they write."""
    with new_database("desk_example") as name:
        with connect(name) as connection:
            connection.execute(definitions("analysis", "monitoring"))
            fill(connection, content)
            _add_verdict(connection)
        yield name


def _add_verdict(connection) -> None:
    """A calm day in the words of the monitoring, whose pipelines have tests of their own."""
    day = {"model_version": "2.0.0", "day": "2026-03-01"}
    connection.execute(
        "INSERT INTO monitoring.reference (model_version, first_day, last_day, facts)"
        " VALUES (%(model_version)s, '2026-02-16', %(day)s, '{}')",
        day,
    )
    connection.execute(
        "INSERT INTO monitoring.days (model_version, day, payments, reports, findings, states)"
        " VALUES (%(model_version)s, %(day)s, 46904, 60, '[]', %(states)s)",
        day | {"states": Jsonb({"inputs": "ok", "scores": "ok"})},
    )
    with connection.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO monitoring.measures (model_version, day, monitor, subject, value, high)"
            " VALUES (%(model_version)s, %(day)s, 'inputs', %(subject)s, %(value)s, 0.1)",
            [day | {"subject": name, "value": at / 400} for at, name in enumerate(FEATURES)],
        )


@pytest.fixture
def database(example: str) -> Iterator[str]:
    with new_database("desk_test", template=example) as name:
        yield name


@pytest.fixture
def client(database: str, lake: Path) -> Iterator[TestClient]:
    with TestClient(create_app(settings_for(database, lake))) as opened:
        yield opened


@pytest.fixture
def new_system(tmp_path: Path) -> Iterator[Settings]:
    """The first minute: PostgreSQL has its tables, and no stream has written anything."""
    duckdb.sql("INSTALL delta")
    with new_database("desk_new") as name:
        with connect(name) as connection:
            connection.execute(definitions())
        yield settings_for(name, tmp_path)


@pytest.fixture(scope="session")
def new_site(tmp_path_factory) -> Iterator[str]:
    """The address of the app in the first minute, for a browser."""
    with new_database("desk_new_site") as name:
        with connect(name) as connection:
            connection.execute(definitions())
        with Server(create_app(settings_for(name, tmp_path_factory.mktemp("empty")))) as url:
            yield url


@pytest.fixture(scope="session")
def site_database(example: str) -> Iterator[str]:
    with new_database("desk_site", template=example) as name:
        yield name


@pytest.fixture(scope="session")
def site(site_database: str, lake: Path) -> Iterator[str]:
    """The address of the whole app, for a browser."""
    with Server(create_app(settings_for(site_database, lake))) as url:
        yield url
