"""The running stack: its two HTTP APIs, the lake and the database."""

from __future__ import annotations

import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import httpx2
import psycopg

# The stream that fills the lake commits after five seconds at most.
QUIET_SECONDS = 6


class Stack:
    def __init__(self) -> None:
        env = os.environ
        self.table = Path(env["LAKE_ROOT"]) / "scored_payments"
        self._simulator = httpx2.Client(base_url=env["SIMULATOR_URL"], timeout=60)
        token = {"Authorization": f"Bearer {env['SCORING_TOKEN']}"}
        self._scoring = httpx2.Client(base_url=env["SCORING_URL"], headers=token, timeout=10)
        self._lake = duckdb.connect()
        self._lake.execute("SET TimeZone = 'UTC'; SET threads = 2; SET memory_limit = '150MB'")
        self._lake.execute("LOAD delta")

    def simulator(self, method: str, path: str, **body: Any) -> dict[str, Any]:
        return self._simulator.request(method, path, json=body or None).raise_for_status().json()

    def wait_until_live(self, seconds: float) -> datetime:
        """Until the days before the live ones are published and stored. Returns the time."""
        deadline = time.monotonic() + seconds
        while not self.simulator("GET", "/status")["live"]:
            if time.monotonic() > deadline:
                raise TimeoutError("The simulator still publishes the days before the live ones")
            time.sleep(0.5)
        with self.paused(deadline - time.monotonic()) as until:
            return until

    @contextmanager
    def paused(self, seconds: float = 300) -> Iterator[datetime]:
        """Simulated time stands still, and all of it is stored. Gives that time.

        Afterwards the bank goes on, unless somebody had paused it before.
        """
        was_running = self.simulator("GET", "/status")["running"]
        status = self.simulator("POST", "/stop")
        try:
            self._wait_until_stored(seconds)
            yield datetime.fromisoformat(status["simulated_time"])
        finally:
            if was_running:
                self.simulator("POST", "/start")

    def _wait_until_stored(self, seconds: float) -> None:
        """The lag alone does not tell. It can be zero in one stream while the stream before it
        still works on payments. So the counters have to stand still too.
        """
        deadline = time.monotonic() + seconds
        before, since = None, time.monotonic()
        while time.monotonic() - since < QUIET_SECONDS:
            if time.monotonic() > deadline:
                raise TimeoutError(f"The streams are still at work: {before}")
            time.sleep(0.5)
            now = self._counters()
            if now is None or now != before:
                before, since = now, time.monotonic()

    def lake(self, sql: str, **values: Any) -> duckdb.DuckDBPyRelation:
        """Run SQL in which `scored_payments` stands for the Delta table."""
        return self._lake.sql(
            sql.replace("scored_payments", f"delta_scan('{self.table}')"), params=values or None
        )

    def register(self, name: str, table: Any) -> None:
        self._lake.register(name, table)

    def days(self) -> list[Path]:
        """The folders of the Delta table. A date in the table has one, an expired one too."""
        dates = self.lake("SELECT DISTINCT event_date FROM scored_payments").fetchall()
        return [self.table / f"event_date={date}" for (date,) in dates]

    def database(self, sql: str, *values: Any) -> list[tuple[Any, ...]]:
        """The connection's parameters are in the variables PGHOST, PGUSER and so on."""
        with psycopg.connect(options="-c TimeZone=UTC") as connection:
            return connection.execute(sql, values).fetchall()

    def _counters(self) -> dict[str, Any] | None:
        """What each stream has read and finished, or None while the service starts again."""
        try:
            streams = self._scoring.get("/v1/streams").raise_for_status().json()["streams"]
        except httpx2.HTTPError:
            return None
        names = ("lag", "messages_in", "acknowledged")
        return {stream["pipeline"]: [stream[name] for name in names] for stream in streams}
