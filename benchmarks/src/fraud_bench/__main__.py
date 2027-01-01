"""`docker compose run --rm bench check`, and the measurements that benchmarks/run.py needs."""

from __future__ import annotations

import argparse
import json
import signal
import sys
from datetime import datetime

from fraud_bench import desk, lesson, measure
from fraud_bench.check import check
from fraud_bench.stack import Stack


def main() -> None:
    parser = argparse.ArgumentParser(prog="bench", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="compare the stores with the simulation")
    waiting = commands.add_parser("wait", help="until the stream has read the days before")
    waiting.add_argument("--seconds", type=float, default=900)
    commands.add_parser("replay", help="how fast the days before the live ones were scored")
    latency = commands.add_parser("latency", help="from the payment to its score and alert")
    latency.add_argument("--speed", type=float, default=60)
    latency.add_argument("--seconds", type=float, default=30)
    outage = commands.add_parser("outage", help="the longest time without a score")
    outage.add_argument("--since", type=datetime.fromisoformat, required=True)
    visited = commands.add_parser("desk", help="work through cases in the Case desk")
    visited.add_argument("--seconds", type=float, default=600)
    played = commands.add_parser("lesson", help="play a lesson until the monitor names its cause")
    played.add_argument("name", help="a file of the folder scenarios, without .yaml")
    played.add_argument("cause", help="such as silent_shops")
    played.add_argument("--seconds", type=float, default=900)
    options = parser.parse_args()

    # `docker stop` sends this signal. The exception lets a paused bank go on.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    stack = Stack()
    match options.command:
        case "check":
            result = check(stack)
        case "wait":
            result = {"stored_until": stack.wait_until_live(options.seconds).isoformat()}
        case "replay":
            result = measure.replay(stack)
        case "latency":
            result = measure.latency(stack, options.speed, options.seconds)
        case "outage":
            result = measure.outage(stack, options.since)
        case "desk":
            result = desk.visit(stack, options.seconds)
        case "lesson":
            result = lesson.play(stack, options.name, options.cause, options.seconds)
    print(json.dumps(result, indent=2))
    sys.exit(bool(result.get("problems")))


if __name__ == "__main__":
    main()
