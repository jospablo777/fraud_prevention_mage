"""The running stack: its two HTTP APIs, the lake and the database."""

from __future__ import annotations

import os
import time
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
        until = self.pause(deadline - time.monotonic())
        self.simulator("POST", "/start")
        return until

    def pause(self, seconds: float = 300) -> datetime:
        """Stop simulated time and wait until all of it is stored. Returns that time.

        The lag alone does not tell. It can be zero in one stream while the stream before it
        still works on payments. So the counters have to stand still too.
        """
        status = self.simulator("POST", "/stop")
        deadline = time.monotonic() + seconds
        before, since = None, time.monotonic()
        while time.monotonic() - since < QUIET_SECONDS:
            if time.monotonic() > deadline:
                raise TimeoutError(f"The streams are still at work: {before}")
            time.sleep(0.5)
            now = self._counters()
            if now is None or now != before:
                before, since = now, time.monotonic()
        return datetime.fromisoformat(status["simulated_time"])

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
