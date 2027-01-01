"""Measures what the case analysis adds to a score, and writes results/cases.json.

    make bench-cases

Six simulated banks live for nine weeks. After the eighth one, the four pipelines of the service
`case-analysis` run once, as they do every day. The last week shows if their answers hold. Only
this script asks the simulation which payments are fraud. The pipelines know what was reported.

It needs Docker for a PostgreSQL, 9 GB of memory, 2 GB of disk and 4 minutes on 10 cores. Two
runs give the same numbers, apart from the times.
"""

from __future__ import annotations

import argparse
import gzip
import json
import statistics
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from itertools import combinations
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import numpy as np
import pandas as pd
import psycopg
from bank import (
    ALERT,
    MORNING,
    PROCESSES,
    ROOT,
    SCHEMA,
    SHARDS,
    TRUTH,
    connect,
    create,
    place,
    postgres,
    prepare,
    quietly,
    raise_alerts,
    read_days,
    report,
    rows,
    settle,
    shard_of_days,
    write_lake,
)
from scipy.stats import spearmanr
from sklearn.ensemble import IsolationForest
from sklearn.metrics import adjusted_rand_score

from data_synthesizer.reports import Reports
from data_synthesizer.rhythm import day_start
from data_synthesizer.simulation import LIVE_DAY, Simulation
from fraud_prevention_pipeline.blocks import load, loaded, run_pipeline
from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.patterns import match
from fraud_prevention_pipeline.risk import LEVELS, level, level_numbers
from fraud_prevention_pipeline.rules import holds, read
from fraud_prevention_pipeline.scorecard import current
from fraud_prevention_pipeline.usual import LABELLED, NAMES, Usual, inputs
from fraud_prevention_pipeline.whatif import RULES

sys.path.insert(0, str(ROOT / "case_desk/src"))

from case_desk.case import next_level
from case_desk.questions import Questions
from case_desk.queue import KEYS

RESULTS = Path(__file__).with_name("results") / "cases.json"
EXAMPLE = ROOT / "case_desk/tests"
PIPELINES = ("learn_usual", "find_patterns", "explain_cases", "describe_model")

BANKS = range(11, 17)
DAYS = range(LIVE_DAY - 42, LIVE_DAY + 21)
NOW = LIVE_DAY + 14  # the morning on which the pipelines run
FIRST_NEW = current().tested_on["first"]  # the first day that the scorecard had not seen
DAYS_IN_LAKE = 30
AT_ONCE = min(3, PROCESSES)  # banks. Each needs up to 2 GB.

TREES = (100, 1000)
JUDGED = 100_000  # payments for the comparison of two forests
ASKED = 100  # alerts for which somebody asks what would change them
REVIEWS = (20, 60, 100)  # cases that somebody decides per day
OPEN_DAYS = 7  # as in the view `review_queue`
NAMED = [one.name for one in LEVELS]
CASE = (
    *("payment_id", "event_time", "model_version", "unusual", "second_opinion", "versions"),
    *("similar_cases", "pattern", "compared_until"),
)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--banks", type=int, nargs="+", default=list(BANKS))
    parser.add_argument("--out", type=Path, default=RESULTS)
    parser.add_argument("--example", action="store_true", help="only make the example of the tests")
    asked = parser.parse_args()
    began = time.perf_counter()
    with postgres() as port, TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        prepare(port, folder)
        if asked.example:
            write_example(port, folder)
            return
        live(asked.banks, DAYS, (port, folder))
        with ProcessPoolExecutor(AT_ONCE, get_context("spawn"), quietly, (port, folder)) as pool:
            found = list(pool.map(measured, asked.banks))
    result = {"banks": asked.banks, "days_after": DAYS.stop - NOW, **together(found)}
    asked.out.write_text(json.dumps(result, indent=1) + "\n")
    print(f"wrote {asked.out} after {(time.perf_counter() - began) / 60:.0f} minutes")


def live(banks: list[int], days: range, settings: tuple[int, str]) -> None:
    with ProcessPoolExecutor(PROCESSES, get_context("spawn"), quietly, settings) as pool:
        tasks = [(bank, shard, days) for bank in banks for shard in range(SHARDS)]
        list(pool.map(shard_of_days, *zip(*tasks, strict=True)))


def learn(
    bank: int, paid: pd.DataFrame, now: int, **forest: int
) -> tuple[dict[str, Any], dict[str, float]]:
    """Runs the pipelines on what the bank knows in the morning of a day.

    Returns what their blocks handed over, and the seconds that each pipeline took. `forest`
    are variables of `learn_usual`.
    """
    known = paid[paid.event_time < at(now) + pd.Timedelta(MORNING, unit="ms")]
    write_lake(place(bank) / "lake", known[known.event_time >= at(now - DAYS_IN_LAKE + 1)])
    create(name := f"cases_{bank}")
    with connect(name) as connection:
        connection.execute(SCHEMA.read_text())
        raise_alerts(connection, known[known.event_time >= at(FIRST_NEW)])
        report(connection, Simulation(seed=bank), range(DAYS.start, now))
    settle(name, place(bank) / "lake")
    outputs, seconds = {}, {}
    for pipeline in PIPELINES:
        began = time.perf_counter()
        variables = forest if pipeline == "learn_usual" else {}
        outputs[pipeline] = run_pipeline(pipeline, **variables)
        while pipeline == "explain_cases" and "save_cases" in run_pipeline(pipeline):
            pass
        seconds[pipeline] = round(time.perf_counter() - began, 1)
    return outputs, seconds


def at(day: int) -> pd.Timestamp:
    return pd.Timestamp(day_start(day), unit="ms", tz="UTC")


def columns(paid: pd.DataFrame) -> dict[str, np.ndarray]:
    return {name: paid[name].to_numpy() for name in FEATURES}


# --- What holds in the week after ---


def measured(bank: int) -> dict[str, Any]:
    paid = read_days(bank)
    outputs, seconds = learn(bank, paid, NOW)
    week = paid[paid.event_time >= at(NOW)]
    with connect(f"cases_{bank}") as connection:
        facts = dict(connection.execute("SELECT name, content FROM analysis.facts").fetchall())
        [(file,)] = connection.execute("SELECT file FROM analysis.forests").fetchall()
        similar = pd.DataFrame(
            connection.execute(
                "SELECT payment_id, similar_cases FROM analysis.cases WHERE event_time >= %s",
                [at(NOW - 7)],
            ).fetchall(),
            columns=["payment_id", "similar"],
        )
    usual = Usual.read(file)
    sample = outputs["learn_usual"]["payments_to_learn"]
    new_alerts = paid[paid.is_alert & (paid.event_time >= at(FIRST_NEW))]
    found = {
        "seconds": seconds,
        "orders": orders(new_alerts, bank),
        "unusual": unusual(week, usual)
        | {"same_labels": same_labels(sample, week), "first_weeks": first_weeks(paid, week, usual)},
        "opinions": opinions(new_alerts),
        "similar": similar_cases(similar.merge(paid, on="payment_id")),
        "patterns": patterns(outputs["find_patterns"], facts["patterns"], paid),
        "rules": {
            question: [kept(rule, week) for rule in one["rules"]]
            for question, one in facts["rules"]["questions"].items()
        },
        "rules_of_thumb": thumbs(facts["rules_of_thumb"]["rules"], week),
        "importance": importance(facts["importance"]["details"]),
        "what_if": what_if(week, usual),
    }
    create(f"cases_{bank}", remove=True)
    return found


def orders(alerts: pd.DataFrame, bank: int) -> dict[str, Any]:
    """What an analyst finds who decides the first cases of the list each evening.

    The alerts of the day join the list. A case leaves it with a decision, with the report of the
    cardholder, or after a week.
    """
    told = Reports.concat([Simulation(seed=bank).reports(day) for day in DAYS])
    told = {one["payment_id"]: one["reported_at"] for one in told.messages()}
    reported = pd.to_datetime(alerts.payment_id.map(told), utc=True, format="ISO8601")
    first = at(FIRST_NEW)
    begins = (alerts.event_time - first).dt.days.to_numpy()
    ends = np.minimum(begins + OPEN_DAYS, (reported - first).dt.days.fillna(np.inf).to_numpy())
    columns = {"probability": alerts.fraud_probability, "expected_loss": alerts.expected_loss}
    cases = pd.DataFrame({"event_time": alerts.event_time, **columns}).to_dict("records")
    for one in cases:
        one["level"] = level(one["probability"]).name
    is_high = np.array([one["level"] == "high" for one in cases])
    stolen, amounts = alerts.stolen.to_numpy(), alerts.amount.to_numpy()

    def found(key: Any, most: int) -> dict[str, int]:
        ranked = np.array(sorted(range(len(cases)), key=lambda place: key(cases[place])))
        decided = np.zeros(len(cases), bool)
        for evening in range(DAYS.stop - FIRST_NEW):
            is_open = (begins <= evening) & (ends > evening) & ~decided
            decided[ranked[is_open[ranked]][:most]] = True
        return {
            "decided": int(decided.sum()),
            "fraud": int((decided & stolen).sum()),
            "euros": int(amounts[decided & stolen].sum()),
            "high": int((decided & is_high).sum()),
        }

    return {
        "days": DAYS.stop - FIRST_NEW,
        "alerts": len(cases),
        "fraud": int(stolen.sum()),
        "euros": int(amounts[stolen].sum()),
        "high": int(is_high.sum()),
        "reviews": {
            f"{most}": {name: found(key, most) for name, key in KEYS.items()} for most in REVIEWS
        },
    }


def unusual(week: pd.DataFrame, usual: Usual) -> dict[str, Any]:
    """Who gets the label of the isolation forest, and how much fraud is among them."""
    label = usual.score(columns(week)) > usual.limit
    levels = level_numbers(week.fraud_probability.to_numpy())
    missed = (week.stolen & ~week.is_alert).to_numpy()
    return {
        "all": counted(week, label),
        "levels": {name: counted(week, label, levels == one) for one, name in enumerate(NAMED)},
        "alerts": counted(week, label, week.is_alert.to_numpy()),
        "without_alert": counted(week, label, ~week.is_alert.to_numpy()),
        "missed_fraud": {"fraud": int(missed.sum()), "labelled": int((missed & label).sum())},
    }


def counted(week: pd.DataFrame, label: np.ndarray, rows: np.ndarray | bool = True) -> dict:
    stolen = week.stolen.to_numpy()
    return {
        "payments": int((rows & np.ones(len(week), bool)).sum()),
        "fraud": int((stolen & rows).sum()),
        "labelled": int((label & rows).sum()),
        "labelled_fraud": int((label & stolen & rows).sum()),
    }


def same_labels(sample: pd.DataFrame, week: pd.DataFrame) -> dict[str, float]:
    """The part of its labels that a forest shares with one that has other random numbers."""
    learned = sample[sample.is_sampled]
    shares = {name: learned[name].value_counts(normalize=True).to_dict() for name in NAMES}
    table = inputs(columns(learned), shares)
    later = inputs(columns(week.sample(JUDGED, random_state=0)), shares)
    found = {}
    for trees in TREES:
        labels = []
        for seed in (1, 2):
            forest = IsolationForest(n_estimators=trees, max_samples=256, random_state=seed)
            forest.fit(table)
            scores = -forest.score_samples(later)
            labels.append(scores > np.quantile(scores, 1 - LABELLED))
        found[f"{trees}"] = float((labels[0] & labels[1]).sum() / labels[0].sum())
    return found


def first_weeks(paid: pd.DataFrame, week: pd.DataFrame, usual: Usual) -> dict[str, float]:
    """What a forest of the first two weeks of the stream says about payments six weeks later.

    `labelled` is the part of them that gets its label, and `same_labels` the part of the newest
    forest's labels that it gives as well.
    """
    first = paid[paid.event_time < at(DAYS.start + 14)].sample(JUDGED, random_state=0)
    fitted = load("fit_usual", "transformer")[0](first.assign(is_sampled=True))
    some = columns(week.sample(JUDGED, random_state=0))
    newest, early = (one.score(some) > one.limit for one in (usual, Usual.read(fitted["file"])))
    return {
        "labelled": float(early.mean()),
        "same_labels": float((newest & early).sum() / newest.sum()),
    }


def opinions(alerts: pd.DataFrame) -> dict[str, Any]:
    """Fraud among the alerts since the training, by what the other models say."""
    second = load("ask_second_opinion", "transformer")[0](alerts).second_opinion
    second = level_numbers(np.array([json.loads(one)["probability"] for one in second]))
    versions = np.array(load("ask_versions", "transformer")[0](alerts).versions.tolist())
    own = level_numbers(alerts.fraud_probability.to_numpy())
    agree = (level_numbers(versions) == own[:, None]).sum(axis=1)
    groups = {"8": agree == 8, "6 or 7": (agree == 6) | (agree == 7), "5 or fewer": agree <= 5}
    stolen = alerts.stolen.to_numpy()

    def among(rows: np.ndarray) -> dict[str, int]:
        return {"alerts": int(rows.sum()), "fraud": int((rows & stolen).sum())}

    return {
        "levels": {name: among(own == one) for one, name in enumerate(NAMED)},
        "second": {
            name: {other: among((own == one) & (second == two)) for two, other in enumerate(NAMED)}
            for one, name in enumerate(NAMED)
        },
        "versions": {
            name: {group: among((own == one) & rows) for group, rows in groups.items()}
            for one, name in enumerate(NAMED)
        },
    }


def similar_cases(alerts: pd.DataFrame) -> dict[str, Any]:
    """How far the twenty closest closed cases tell the outcome of an alert of the last week."""
    alerts = alerts[alerts.similar.notna()]
    fraud = np.array([one["fraud"] for one in alerts.similar])
    share = fraud / np.array([one["count"] for one in alerts.similar])
    stolen = alerts.stolen.to_numpy()
    groups = {"0": (0, 0), "1 to 9": (1, 9), "10 to 14": (10, 14), "15 to 20": (15, 20)}
    found = {name: (fraud >= low) & (fraud <= high) for name, (low, high) in groups.items()}
    return {
        "error_of_score": float(np.mean((alerts.fraud_probability - stolen) ** 2)),
        "error_of_share": float(np.mean((share - stolen) ** 2)),
        "by_fraud": {
            name: {"alerts": int(those.sum()), "fraud": int((those & stolen).sum())}
            for name, those in found.items()
        },
    }


def patterns(outputs: dict[str, Any], facts: dict[str, Any], paid: pd.DataFrame) -> dict[str, Any]:
    """Do the groups follow the schemes of the thieves, and do two halves give the same ones?"""
    payments = outputs["payments_to_learn"]
    fraud = payments[payments.is_reported].merge(paid[["payment_id", *TRUTH]], on="payment_id")
    fraud = fraud[fraud.stolen]
    group = load("group_frauds", "transformer")[0]
    odd = payments.card_id.str[-1].isin(list("13579"))
    halves = [
        match(columns(fraud), found["patterns"])[0]
        for half in (odd, ~odd)
        for found in [
            group(
                outputs["days_to_learn"],
                payments[half | ~payments.is_reported],
                outputs["closed_cases"],
            )
        ]
    ]
    return {
        "like_the_schemes": float(
            adjusted_rand_score(fraud.scheme, match(columns(fraud), facts)[0])
        ),
        "like_each_other": float(adjusted_rand_score(*halves)),
        "names": [one["name"] for one in facts["groups"]],
    }


def kept(rule: dict[str, Any], week: pd.DataFrame) -> dict[str, Any]:
    """A suggested rule in the week after. `worth` is what it saves less what reviews cost."""
    card, hit = current(), holds(read(rule["conditions"]), columns(week))
    found = {"text": rule["text"]}
    for name, those in (("all", hit), ("without_alert", hit & ~week.is_alert.to_numpy())):
        stolen = week[those & week.stolen.to_numpy()]
        saved = stolen.amount.sum() + card.fraud_fee * len(stolen)
        found[name] = {
            "payments": int(those.sum()),
            "fraud": len(stolen),
            "worth": round(float(saved - card.review_cost * those.sum())),
        }
    return found


def thumbs(rules: list[dict[str, Any]], week: pd.DataFrame) -> dict[str, int]:
    """How many payments the rules of thumb cover, and how many of them have a high score."""
    high = week.fraud_probability.to_numpy() >= LEVELS[-1].start
    under = np.zeros(len(week), bool)
    for rule in rules:
        under |= holds(read(rule["conditions"]), columns(week))
    return {
        "rules": len(rules),
        "payments": int(under.sum()),
        "high": int((under & high).sum()),
        "all_high": int(high.sum()),
    }


def importance(details: dict[str, Any]) -> dict[str, Any]:
    """How alike the seven lists are. 1 is the same order and 0 is chance."""
    places = pd.DataFrame({name: one["places"] for name, one in details.items()}).T
    pairs = [spearmanr(places[a], places[b]).statistic for a, b in combinations(places, 2)]
    return {
        "alike": float(np.mean(pairs)),
        "least_alike": float(np.min(pairs)),
        "agreed": [name for name, one in details.items() if one["agree"]],
        "order": places.median(axis=1).sort_values(kind="stable").index.tolist(),
    }


def what_if(week: pd.DataFrame, usual: Usual) -> dict[str, Any]:
    """How often a small change brings an alert to the next level, and how long the search takes.

    No real payment may break one of the rules that refuse impossible combinations.
    """
    desk, found, seconds = Questions(), [], []
    alerts = week[week.is_alert].sample(ASKED, random_state=0)
    table = alerts[list(FEATURES)].astype(object)
    for values in table.where(table.notna(), None).to_dict("records"):
        target = next_level(level(desk.score(values)).name)
        began = time.perf_counter()
        options = desk.smallest_changes(values, target, usual)["options"]
        seconds.append(time.perf_counter() - began)
        found.append(min((len(one["changes"]) for one in options), default=0))
    broken = sum((~rule.holds(columns(week))).sum() for rule in RULES)
    return {
        "alerts": len(found),
        "one_change": found.count(1),
        "two_changes": found.count(2),
        "milliseconds": float(1000 * np.median(seconds)),
        "payments": len(week),
        "broken_rules": int(broken),
    }


def together(banks: list[Any]) -> Any:
    """Sums of counts, medians of other numbers, and a list with the rest of all banks."""
    first = banks[0]
    if isinstance(first, dict):
        return {name: together([one[name] for one in banks]) for name in first}
    if isinstance(first, int):
        return sum(banks)
    if isinstance(first, float):
        return {"median": round(statistics.median(banks), 4), "banks": [round(x, 4) for x in banks]}
    return banks


# --- The example of the web app's tests ---


def write_example(port: int, folder: str, bank: int = 1, trees: int = 25, sample: int = 60) -> None:
    """Some cases of a bank with everything that their pages show, on the first live morning.

    A forest of 25 trees on 10,000 payments has a tenth of the size. Its labels are less stable,
    and no test minds.
    """
    loaded("fit_usual", "transformer")[0].__globals__["TREES"] = trees
    live([bank], range(DAYS.start, LIVE_DAY + 1), (port, folder))
    paid = read_days(bank)
    learn(bank, paid, LIVE_DAY, sample=10_000)
    with connect(f"cases_{bank}") as connection:
        content = dict(tables(connection, sample))
    cases = [one["payment_id"] for one in content["alerts"]]
    opened = paid[paid.payment_id.isin(content.pop("open"))]
    around = (
        paid.card_id.isin(opened.card_id)
        | paid.device_id.isin(opened.device_id.dropna())
        | paid.payment_id.isin([*cases, *_mentioned(content["analysis.facts"])])
        | (np.random.default_rng(0).random(len(paid)) < 1 / 4000)
    )
    recent = (paid.event_time >= at(LIVE_DAY - DAYS_IN_LAKE + 1)) & (
        paid.event_time < at(LIVE_DAY) + pd.Timedelta(MORNING, unit="ms")
    )
    payments = paid[around & recent].drop(columns=[*TRUTH, "review_cost"])
    with connect(f"cases_{bank}") as connection:
        content["fraud_reports"] = rows(
            connection,
            "SELECT payment_id, card_id, amount, reported_at FROM fraud_reports"
            " WHERE payment_id = ANY(%s)",
            [[*cases, *payments.payment_id]],
        )
    create(f"cases_{bank}", remove=True)
    text = json.dumps(content, separators=(",", ":"), ensure_ascii=False)
    (EXAMPLE / "example.json.gz").write_bytes(gzip.compress(text.encode(), mtime=0))
    payments.to_parquet(
        EXAMPLE / "example.parquet", compression="zstd", compression_level=19, index=False
    )
    for file in sorted(EXAMPLE.glob("example.*")):
        print(f"wrote {file}, {file.stat().st_size:,} bytes")


def tables(connection: psycopg.Connection, sample: int) -> Iterator[tuple[str, Any]]:
    """The rows for some open cases of each kind, and for the closed ones that they mention."""
    cases = pd.DataFrame(
        connection.execute(
            """
            SELECT payment_id, event_time, loss, bots, unusual, second, similar_cases
            FROM (
                SELECT payment_id, min(event_time) AS event_time, max(expected_loss) AS loss,
                    max(fraud_probability) AS probability, bool_and(detector <> 'model') AS bots
                FROM alerts GROUP BY payment_id
            ) AS flagged
            JOIN LATERAL (
                SELECT (c.unusual ->> 'label')::boolean AS unusual, c.similar_cases,
                    abs((c.second_opinion ->> 'probability')::float8 - probability) AS second
                FROM analysis.cases AS c WHERE c.payment_id = flagged.payment_id
            ) AS answers ON true
            WHERE event_time > (SELECT max(event_time) FROM alerts) - interval '7 days'
              AND NOT EXISTS (SELECT FROM fraud_reports AS r
                              WHERE r.payment_id = flagged.payment_id)
            ORDER BY loss DESC
            """
        ).fetchall(),
        columns=["payment_id", "event_time", "loss", "bots", "unusual", "second", "similar"],
    )
    chosen = pd.concat(
        [
            cases.head(10),
            cases.nlargest(5, "second"),
            cases[cases.unusual.fillna(False).astype(bool)].tail(4),
            cases[cases.bots].tail(4),
            cases.tail(3),
            cases.nlargest(1, "event_time"),
        ]
    ).drop_duplicates("payment_id")
    yield "open", chosen.payment_id.tolist()
    past = {
        one["payment_id"]
        for similar in chosen.similar.dropna()
        for one in similar["closest"] + similar["exception"]
    }
    facts = rows(connection, "SELECT name, first_day, last_day, content FROM analysis.facts")
    dots = next(one["content"] for one in facts if one["name"] == "sample")
    closed = connection.execute(
        "SELECT payment_id FROM alerts WHERE payment_id = ANY(%s)"
        " AND event_time < (SELECT max(event_time) FROM alerts) - interval '7 days'",
        [dots["payment_id"]],
    )
    closed = {number for (number,) in closed}
    kept = [place for place, number in enumerate(dots["payment_id"]) if number in closed][:sample]
    for name, values in dots.items():
        if name in ("points", "places"):
            dots[name] = {detail: [some[at] for at in kept] for detail, some in values.items()}
        else:
            dots[name] = [values[at] for at in kept]
    yield "analysis.facts", facts
    wanted = [[*chosen.payment_id, *past, *dots["payment_id"]]]
    for table, names in (("alerts", ALERT), ("analysis.cases", CASE)):
        query = f"SELECT {', '.join(names)} FROM {table} WHERE payment_id = ANY(%s)"
        yield table, rows(connection, query, wanted)
    forest = "SELECT last_day, first_day, payments, file FROM analysis.forests"
    yield "analysis.forests", rows(connection, forest)


def _mentioned(facts: list[dict[str, Any]]) -> Iterator[str]:
    """Payments without an alert of their own that a page links to."""
    content = {one["name"]: one["content"] for one in facts}
    yield from (one["payment_id"] for one in content["unusual_payments"]["shown"])
    yield from (number for one in content["patterns"]["groups"] for number in one["examples"])


if __name__ == "__main__":
    main()
