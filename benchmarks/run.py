# /// script
# requires-python = ">=3.12"
# ///
"""Measures a fresh stack in Docker and writes results/version-2.json.

    uv run benchmarks/run.py

It starts the services with a project name, ports and volumes of its own, publishes six weeks
of payments at once, runs live at three speeds, kills one container after the other, compares
the stores with the simulation, and removes everything it made except the images. It needs
about 4 GB of memory and twelve minutes.
"""

from __future__ import annotations

import json
import os
import platform
import subprocess
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RESULTS = Path(__file__).with_name("results") / "version-2.json"
PROJECT = "fraud-benchmark"
PORTS = {
    "KAFKA_PORT": "19392",
    "SIMULATOR_PORT": "18300",
    "SCORING_PORT": "18390",
    "DASHBOARD_PORT": "18351",
    "KAFKA_UI_PORT": "18380",
}
# Ten times the usual speed, so that no hour of the day has long gaps between payments.
SPEED = {"SPEED": "600"}
SERVICES = ("broker", "postgres", "simulator", "scoring")
IMAGES = ("simulator", "scoring", "dashboard")
SPEEDS = (60, 600, 6000)


def main() -> None:
    compose("down", "--volumes", "--remove-orphans")
    try:
        results = measure()
    finally:
        compose("down", "--volumes", "--remove-orphans")
    RESULTS.parent.mkdir(exist_ok=True)
    RESULTS.write_text(json.dumps(results, indent=2) + "\n")
    print(f"wrote {RESULTS.relative_to(ROOT)}")
    if results["check"]["problems"]:
        raise SystemExit(f"The stores are wrong: {results['check']['problems']}")


def measure() -> dict[str, Any]:
    compose("build", *IMAGES)
    with peak_memory() as replay_memory:
        compose("up", "--detach", "--wait", *SERVICES)
        bench("wait")
    replay = report("replay", bench("replay"))
    with peak_memory() as live_memory:
        latency = [
            report("latency", bench("latency", "--speed", str(speed), "--seconds", "30"))
            for speed in SPEEDS
        ]
    crashes = [report("crash", crash(*one)) for one in CRASHES]
    check = report("check", bench("check"))
    payments = check["payments"]["stored"]
    logs = {name: len(compose("logs", "--no-log-prefix", name)) for name in SERVICES}
    return {
        "measured_on": datetime.now(UTC).date().isoformat(),
        "machine": machine(),
        "replay": replay | {"peak_memory_mb": replay_memory},
        "latency": latency,
        "live_peak_memory_mb": live_memory,
        "crashes": crashes,
        "check": check,
        "log_bytes_per_payment": round(sum(logs.values()) / payments, 2),
        "lake": lake(),
        "image_mb": images(),
    }


# What is stopped, how, and for how many seconds. KILL gives a process no time to finish
# anything. PostgreSQL stays away for longer than a stream waits before it tries again.
CRASHES = (
    ("scoring", "TERM", 0),
    ("scoring", "KILL", 0),
    ("workers", "KILL", 0),
    ("simulator", "KILL", 0),
    ("postgres", "KILL", 20),
    ("broker", "KILL", 0),
)


# The Python processes in which the scoring service runs its blocks. Linux ends one of them when
# the container has no memory left. The image has no `pkill`.
KILL_WORKERS = """
import os, pathlib, signal

def is_worker(process):
    try:
        words = (process / "cmdline").read_text().split(chr(0))
    except OSError:
        return False  # it has ended by itself
    return any(word.endswith("runtime/worker.py") for word in words[:3])

workers = [int(one.name) for one in pathlib.Path("/proc").glob("[0-9]*") if is_worker(one)]
for worker in workers:
    os.kill(worker, signal.SIGKILL)
raise SystemExit(None if workers else "no Python worker is running")
"""


def crash(service: str, signal: str, away: int) -> dict[str, Any]:
    time.sleep(5)  # the measurement before this one stopped the payments for a moment
    began = datetime.now(UTC)
    if service == "workers":
        compose("exec", "-T", "scoring", "python", "-c", KILL_WORKERS)
    elif signal == "TERM":
        compose("restart", service)
    else:
        compose("kill", "--signal", signal, service)
        time.sleep(away)
        compose("up", "--detach", "--no-deps", service)
    time.sleep(40)
    outage = bench("outage", "--since", began.isoformat())
    return {"container": service, "signal": signal, "seconds_away": away, **outage}


def bench(*arguments: str) -> dict[str, Any]:
    """Runs a command of `fraud_bench` next to the stack."""
    return json.loads(compose("run", "--rm", "--no-deps", "--quiet-pull", "bench", *arguments))


def compose(*arguments: str) -> str:
    done = subprocess.run(
        ["docker", "compose", "--project-name", PROJECT, *arguments],
        cwd=ROOT,
        env=os.environ | PORTS | SPEED,
        capture_output=True,
        text=True,
    )
    # `bench check` ends with 1 if it found a problem, and still prints its result.
    if done.returncode and not done.stdout.startswith("{"):
        raise SystemExit(f"docker compose {' '.join(arguments)} failed:\n{done.stderr[-3000:]}")
    return done.stdout


@contextmanager
def peak_memory() -> Iterator[dict[str, int]]:
    """The most memory of each container in MB, looked at every two seconds."""
    peaks: dict[str, int] = {}
    ended = threading.Event()

    def look() -> None:
        while not ended.wait(2):
            command = ["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}"]
            lines = subprocess.run(command, capture_output=True, text=True).stdout.splitlines()
            for name, used, *_ in map(str.split, lines):
                if name.startswith(PROJECT):
                    service = name.removeprefix(f"{PROJECT}-").rsplit("-", 1)[0]
                    if service in SERVICES:
                        peaks[service] = max(peaks.get(service, 0), megabytes(used))

    watcher = threading.Thread(target=look)
    watcher.start()
    try:
        yield peaks
    finally:
        ended.set()
        watcher.join()


def megabytes(text: str) -> int:
    """`docker stats` counts in binary units: 512MiB are 537 MB."""
    for unit, size in (("GiB", 1024**3), ("MiB", 1024**2), ("KiB", 1024), ("B", 1)):
        if text.endswith(unit):
            return round(float(text.removesuffix(unit)) * size / 1e6)
    raise ValueError(text)


def lake() -> dict[str, int]:
    """The Delta table after the crashes, files that wait for their deletion included."""
    script = """
        cd /var/lib/lake/scored_payments
        du --summarize --block-size=1000000 . | cut -f1
        find . -name '*.parquet' | wc -l
    """
    size, files = compose("exec", "-T", "scoring", "sh", "-c", script).split()
    return {"mb": int(size), "files": int(files)}


def images() -> dict[str, int]:
    """The sum of the layers in MB.

    `docker images` counts the compressed layers too if Docker keeps images in containerd.
    """
    sizes = {}
    for name in IMAGES:
        image = f"jospablo777/fraud-prevention-{name}:2.1.0"
        command = ["docker", "history", "--human=false", "--format", "{{.Size}}", image]
        layers = subprocess.run(command, capture_output=True, text=True, check=True).stdout.split()
        sizes[name] = round(sum(map(int, layers)) / 1e6)
    return sizes


def machine() -> dict[str, Any]:
    template = '{"cpus": {{.NCPU}}, "memory": {{.MemTotal}}, "docker": "{{.ServerVersion}}"}'
    docker = json.loads(
        subprocess.run(["docker", "info", "--format", template], capture_output=True).stdout
    )
    if platform.system() == "Darwin":
        command = ["sysctl", "-n", "machdep.cpu.brand_string"]
        processor = subprocess.run(command, capture_output=True, text=True).stdout.strip()
    else:
        processor = platform.processor() or platform.machine()
    return {
        "processor": processor,
        "docker_cpus": docker["cpus"],
        "docker_memory_gb": round(docker["memory"] / 1e9, 1),
        "docker": docker["docker"],
    }


def report(name: str, result: dict[str, Any]) -> dict[str, Any]:
    print(name, json.dumps(result), flush=True)
    return result


if __name__ == "__main__":
    main()
