"""Everything the desk reads from PostgreSQL, and the four things it writes.

The alerts, the reports and the decisions are tables of the whole system. The service
`case-analysis` owns the schema `analysis`, and until it ran once, the desk works without it.
The schema `desk` belongs to this app.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from threading import Lock
from typing import Any

from psycopg import Connection
from psycopg.types.json import Jsonb

from case_desk.settings import Settings
from fraud_prevention_pipeline.usual import Usual, knows
from web_kit.serve import connections

CLOSED_AFTER = timedelta(days=7)  # as in the view `review_queue`
MOST_CLOSED = 100

TABLES = """
CREATE SCHEMA IF NOT EXISTS desk;
-- What analysts did with a case, in order. Rows are only added, so it can be read later what
-- somebody had seen before a decision.
CREATE TABLE IF NOT EXISTS desk.steps (
    step_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id text NOT NULL,
    kind       text NOT NULL
        CHECK (kind IN ('check', 'scenario', 'feedback', 'state', 'decision')),
    analyst    text NOT NULL CHECK (analyst <> ''),
    content    jsonb NOT NULL,
    made_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS steps_by_payment ON desk.steps (payment_id, step_id);
-- Rules that analysts propose, with the result that they saw.
CREATE TABLE IF NOT EXISTS desk.rules (
    rule_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    conditions   jsonb NOT NULL,
    note         text NOT NULL DEFAULT '',
    tested       jsonb NOT NULL,
    analyst      text NOT NULL CHECK (analyst <> ''),
    proposed_at  timestamptz NOT NULL DEFAULT now(),
    withdrawn_at timestamptz
);
-- Closed cases that an analyst decided again without knowing how they ended.
CREATE TABLE IF NOT EXISTS desk.practice (
    answer_id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id  text NOT NULL,
    analyst     text NOT NULL CHECK (analyst <> ''),
    shown       text NOT NULL CHECK (shown IN ('facts', 'score', 'reasons')),
    decision    text NOT NULL CHECK (decision IN ('fraud', 'genuine')),
    was_fraud   boolean NOT NULL,
    amount      double precision NOT NULL,
    seconds     double precision NOT NULL,
    answered_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS practice_once ON desk.practice (analyst, payment_id);
"""

# One row per payment, as the view `review_queue` has it. The evidence of the scorecard holds
# the points and the values of the 17 details.
FLAGGED = """
    SELECT payment_id,
        min(event_time) AS event_time, min(card_id) AS card_id,
        min(amount)::double precision AS amount, min(merchant_id) AS merchant_id,
        min(category) AS category, min(channel) AS channel, min(device_id) AS device_id,
        min(city) AS city, min(country) AS country,
        max(fraud_probability) AS probability, max(expected_loss) AS expected_loss,
        max(model_version) AS model_version,
        array_agg(detector ORDER BY detector DESC) AS detectors,
        jsonb_object_agg(detector, evidence) AS evidence
    FROM alerts
"""
OUTCOME = """
    LEFT JOIN fraud_reports AS report USING (payment_id)
    LEFT JOIN LATERAL (
        SELECT decision, analyst, decided_at FROM reviews
        WHERE reviews.payment_id = flagged.payment_id
        ORDER BY decided_at DESC, review_id DESC LIMIT 1
    ) AS review ON true
"""
STATE = """
    LEFT JOIN LATERAL (
        SELECT content ->> 'state' AS state, analyst AS state_of FROM desk.steps
        WHERE steps.payment_id = flagged.payment_id AND kind = 'state'
        ORDER BY step_id DESC LIMIT 1
    ) AS latest ON true
"""


class Store:
    def __init__(self, settings: Settings) -> None:
        self.pool = connections(settings, read_only=False)
        self._has_tables = False
        self._lock = Lock()
        self._forest: tuple[date, Usual] | None = None

    @contextmanager
    def _connection(self) -> Iterator[Connection]:
        """A transaction. The tables of this app exist before the first one."""
        with self.pool.connection() as connection:
            if not self._has_tables:
                self._create_tables(connection)
            yield connection

    def _create_tables(self, connection: Connection) -> None:
        """A page asks for several things at once, and two requests must not create them both."""
        with self._lock:
            if not self._has_tables:
                connection.execute(TABLES)
                connection.commit()
                self._has_tables = True

    # --- Cases ---

    def queue(self) -> dict[str, Any]:
        """All open cases with what stands out about them, and the time of the newest alert."""
        with self._connection() as connection:
            [clock] = connection.execute(
                "SELECT max(event_time) AS now, max(stored_at) AS stored_at FROM alerts"
            ).fetchall()
            analysed = _has_analysis(connection)
            rows = connection.execute(
                f"""
                WITH flagged AS (
                    {FLAGGED} WHERE event_time > %(now)s::timestamptz - %(closed_after)s::interval
                    GROUP BY payment_id
                )
                SELECT flagged.payment_id, flagged.event_time, flagged.card_id, flagged.amount,
                    category, channel, country, probability, expected_loss, detectors,
                    state, state_of,
                    evidence -> 'model' -> 'points' AS points,
                    {"(unusual ->> 'label')::boolean" if analysed else "NULL"} AS unusual,
                    {"second_opinion -> 'probability'" if analysed else "NULL"} AS second
                FROM flagged {OUTCOME} {STATE}
                {"LEFT JOIN analysis.cases AS analysed USING (payment_id)" if analysed else ""}
                WHERE report.payment_id IS NULL AND review.decision IS NULL
                ORDER BY flagged.payment_id
                """,
                {"now": clock["now"], "closed_after": CLOSED_AFTER},
            ).fetchall()
        return clock | {"cases": rows}

    def decided(self) -> list[dict[str, Any]]:
        """The last decisions of the analysts, with what the cardholders said since."""
        with self._connection() as connection:
            return connection.execute(
                f"""
                WITH latest AS (
                    SELECT DISTINCT ON (payment_id) payment_id, decision, analyst, note, decided_at
                    FROM reviews ORDER BY payment_id, decided_at DESC, review_id DESC
                ), newest AS (SELECT * FROM latest ORDER BY decided_at DESC LIMIT {MOST_CLOSED}),
                flagged AS ({FLAGGED} WHERE payment_id IN (SELECT payment_id FROM newest)
                    GROUP BY payment_id)
                SELECT newest.*, event_time, flagged.card_id, flagged.amount, category, channel,
                    country, probability, expected_loss, reported_at,
                    'model' = ANY(detectors) AS has_details
                FROM newest LEFT JOIN flagged USING (payment_id)
                LEFT JOIN fraud_reports USING (payment_id)
                ORDER BY decided_at DESC
                """
            ).fetchall()

    def alert(self, payment_id: str) -> dict[str, Any] | None:
        """A flagged payment with its evidence and its outcome."""
        with self._connection() as connection:
            return connection.execute(
                f"""
                WITH flagged AS ({FLAGGED} WHERE payment_id = %(payment_id)s GROUP BY payment_id)
                SELECT flagged.*, reported_at, decision, analyst, decided_at,
                    event_time > (SELECT max(event_time) FROM alerts) - %(closed_after)s::interval
                        AS is_recent
                FROM flagged {OUTCOME}
                """,
                {"payment_id": payment_id, "closed_after": CLOSED_AFTER},
            ).fetchone()

    def outcome(self, payment_id: str) -> dict[str, Any]:
        """What is known about a payment without an alert."""
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT (SELECT reported_at FROM fraud_reports WHERE payment_id = %(id)s),
                    review.decision, review.analyst, review.decided_at
                FROM (SELECT 1) AS one LEFT JOIN LATERAL (
                    SELECT decision, analyst, decided_at FROM reviews WHERE payment_id = %(id)s
                    ORDER BY decided_at DESC, review_id DESC LIMIT 1
                ) AS review ON true
                """,
                {"id": payment_id},
            ).fetchone()
        return row or {}

    def analysis(self, payment_id: str) -> dict[str, Any] | None:
        """What the case analysis found out about an alert. It needs up to a minute."""
        with self._connection() as connection:
            if not _has_analysis(connection):
                return None
            return connection.execute(
                "SELECT unusual, second_opinion, versions, similar_cases, pattern, compared_until"
                " FROM analysis.cases WHERE payment_id = %s",
                [payment_id],
            ).fetchone()

    def past(self, payment_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        """Alerts of the scorecard by their payment, with the 17 details."""
        with self._connection() as connection:
            rows = connection.execute(
                "SELECT payment_id, event_time, card_id, amount::double precision AS amount,"
                " category, channel, country, fraud_probability AS probability,"
                " evidence -> 'values' AS values, evidence -> 'points' AS points"
                " FROM alerts WHERE detector = 'model' AND payment_id = ANY(%s)",
                [list(payment_ids)],
            ).fetchall()
        return {row["payment_id"]: row for row in rows}

    def outcomes(self, payment_ids: Sequence[str]) -> dict[str, str]:
        """`reported`, `fraud` or `genuine` for those with an outcome, `alert` for open cases."""
        values = [list(payment_ids)]
        with self._connection() as connection:
            alerts = connection.execute(
                "SELECT DISTINCT payment_id FROM alerts WHERE payment_id = ANY(%s)", values
            ).fetchall()
            reviews = connection.execute(
                "SELECT DISTINCT ON (payment_id) payment_id, decision FROM reviews"
                " WHERE payment_id = ANY(%s) ORDER BY payment_id, decided_at DESC, review_id DESC",
                values,
            ).fetchall()
            reports = connection.execute(
                "SELECT payment_id FROM fraud_reports WHERE payment_id = ANY(%s)", values
            ).fetchall()
        return (
            {row["payment_id"]: "alert" for row in alerts}
            | {row["payment_id"]: row["decision"] for row in reviews}
            | {row["payment_id"]: "reported" for row in reports}
        )

    # --- What the case analysis wrote about many payments ---

    def fact(self, name: str) -> dict[str, Any] | None:
        """One row of `analysis.facts`, with the days that it describes."""
        with self._connection() as connection:
            if not _has_analysis(connection):
                return None
            return connection.execute(
                "SELECT name, first_day, last_day, content FROM analysis.facts WHERE name = %s",
                [name],
            ).fetchone()

    def usual(self, paid_at: datetime | None = None) -> Usual | None:
        """The newest forest. Its file is read again only if there is a newer one.

        With the time of a payment, there is none if this forest does not know its days.
        """
        with self._connection() as connection:
            if not _has_analysis(connection):
                return None
            newest = connection.execute(
                "SELECT first_day, last_day FROM analysis.forests ORDER BY last_day DESC LIMIT 1"
            ).fetchone()
            if newest is None or (paid_at and not knows(**newest, paid_at=paid_at)):
                return None
            if self._forest is None or self._forest[0] != newest["last_day"]:
                row = connection.execute(
                    "SELECT file FROM analysis.forests WHERE last_day = %(last_day)s", newest
                ).fetchone()
                self._forest = newest["last_day"], Usual.read(row["file"])
        return self._forest[1]

    def verdict(self) -> dict[str, Any] | None:
        """What the monitoring found on its last day, and how far each detail has moved."""
        with self._connection() as connection:
            if not _exists(connection, "monitoring.days"):
                return None
            day = connection.execute(
                "SELECT model_version, day, payments, findings, states FROM monitoring.days"
                " JOIN monitoring.reference USING (model_version)"
                " ORDER BY set_at DESC, day DESC LIMIT 1"
            ).fetchone()
            if day is None:
                return None
            inputs = connection.execute(
                "SELECT subject AS feature, value, usual, high FROM monitoring.measures"
                " WHERE model_version = %(model_version)s AND day = %(day)s AND monitor = 'inputs'"
                " ORDER BY subject",
                day,
            ).fetchall()
            first = connection.execute(
                "SELECT first_day, last_day FROM monitoring.reference"
                " WHERE model_version = %(model_version)s",
                day,
            ).fetchone()
        return day | {"tested": first, "inputs": inputs}

    # --- What analysts did ---

    def steps(self, payment_id: str) -> list[dict[str, Any]]:
        with self._connection() as connection:
            return connection.execute(
                "SELECT step_id, kind, analyst, content, made_at FROM desk.steps"
                " WHERE payment_id = %s ORDER BY step_id",
                [payment_id],
            ).fetchall()

    def add_step(
        self, payment_id: str, kind: str, analyst: str, content: Mapping[str, Any]
    ) -> None:
        """A decision also goes to `reviews`, where the other services look for it."""
        with self._connection() as connection:
            connection.execute(
                "INSERT INTO desk.steps (payment_id, kind, analyst, content)"
                " VALUES (%s, %s, %s, %s)",
                [payment_id, kind, analyst, Jsonb(content)],
            )
            if kind == "decision":
                connection.execute(
                    "INSERT INTO reviews (payment_id, decision, analyst, note)"
                    " VALUES (%s, %s, %s, %s)",
                    [payment_id, content["decision"], analyst, content["note"]],
                )

    def feedback(self) -> dict[str, Any]:
        """What the analysts said about the reasons, and how their decisions ended.

        The last answer of an analyst about a case counts. A decision is checked against the
        report of the cardholder once the case is a week old.
        """
        with self._connection() as connection:
            answers = connection.execute(
                """
                WITH latest AS (
                    SELECT DISTINCT ON (payment_id, analyst) content FROM desk.steps
                    WHERE kind = 'feedback' ORDER BY payment_id, analyst, step_id DESC
                )
                SELECT content ->> 'answer' AS answer, count(*) AS cases FROM latest
                GROUP BY answer ORDER BY answer
                """
            ).fetchall()
            doubted = connection.execute(
                """
                WITH latest AS (
                    SELECT DISTINCT ON (payment_id, analyst) content FROM desk.steps
                    WHERE kind = 'feedback' ORDER BY payment_id, analyst, step_id DESC
                )
                SELECT feature, count(*) AS cases
                FROM latest, jsonb_array_elements_text(content -> 'features') AS feature
                WHERE content ->> 'answer' = 'wrong' GROUP BY feature ORDER BY cases DESC, feature
                """
            ).fetchall()
            [decisions] = connection.execute(
                """
                WITH latest AS (
                    SELECT DISTINCT ON (payment_id) payment_id, content FROM desk.steps
                    WHERE kind = 'decision' ORDER BY payment_id, step_id DESC
                )
                SELECT count(*) AS cases,
                    count(*) FILTER (WHERE content ->> 'decision' = 'fraud') AS fraud,
                    percentile_cont(0.5) WITHIN GROUP (
                        ORDER BY (content ->> 'seconds')::double precision) AS seconds,
                    count(*) FILTER (WHERE (content ->> 'decision' = 'fraud')
                        = (content -> 'score' ->> 'level' = 'high')) AS as_the_score
                FROM latest
                """
            ).fetchall()
        return {"answers": answers, "doubted": doubted, "decisions": decisions}

    # --- Rules ---

    def rules(self) -> list[dict[str, Any]]:
        with self._connection() as connection:
            return connection.execute(
                "SELECT rule_id, conditions, note, tested, analyst, proposed_at FROM desk.rules"
                " WHERE withdrawn_at IS NULL ORDER BY rule_id DESC"
            ).fetchall()

    def add_rule(
        self, conditions: list[dict[str, Any]], note: str, tested: Mapping[str, Any], analyst: str
    ) -> int:
        with self._connection() as connection:
            row = connection.execute(
                "INSERT INTO desk.rules (conditions, note, tested, analyst)"
                " VALUES (%s, %s, %s, %s) RETURNING rule_id",
                [Jsonb(conditions), note, Jsonb(tested), analyst],
            ).fetchone()
        return row["rule_id"]

    def withdraw_rule(self, rule_id: int) -> bool:
        with self._connection() as connection:
            return bool(
                connection.execute(
                    "UPDATE desk.rules SET withdrawn_at = now()"
                    " WHERE rule_id = %s AND withdrawn_at IS NULL",
                    [rule_id],
                ).rowcount
            )

    def known(self) -> tuple[list[str], list[str], datetime | None]:
        """For a test of a rule: the reported payments, the flagged ones, and the time before
        which a payment is closed."""
        with self._connection() as connection:
            reported = connection.execute("SELECT payment_id FROM fraud_reports").fetchall()
            flagged = connection.execute(
                "SELECT payment_id FROM alerts WHERE detector <> 'model'"
            ).fetchall()
            [newest] = connection.execute("SELECT max(event_time) AS time FROM alerts").fetchall()
        return (
            [row["payment_id"] for row in reported],
            [row["payment_id"] for row in flagged],
            newest["time"] and newest["time"] - CLOSED_AFTER,
        )

    # --- Practice ---

    def practice_case(self, analyst: str) -> str | None:
        """A closed alert by chance that this analyst has not practiced with yet.

        All have the same chance, so a score of 20% is fraud as often as in the daily work.
        """
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT payment_id FROM alerts
                WHERE detector = 'model'
                  AND event_time < (SELECT max(event_time) FROM alerts)
                                   - %(closed_after)s::interval
                  AND NOT EXISTS (SELECT FROM desk.practice AS known
                                  WHERE known.payment_id = alerts.payment_id
                                    AND known.analyst = %(analyst)s)
                ORDER BY random() LIMIT 1
                """,
                {"closed_after": CLOSED_AFTER, "analyst": analyst},
            ).fetchone()
        return row and row["payment_id"]

    def add_answer(self, answer: Mapping[str, Any]) -> dict[str, Any]:
        """Keeps an answer, and says if the cardholder had reported the payment.

        Only the first answer about a case counts, because after it the analyst knows the end.
        """
        with self._connection() as connection:
            return connection.execute(
                """
                INSERT INTO desk.practice
                    (payment_id, analyst, shown, decision, was_fraud, amount, seconds)
                SELECT payment_id, %(analyst)s, %(shown)s, %(decision)s,
                    EXISTS (SELECT FROM fraud_reports AS r WHERE r.payment_id = a.payment_id),
                    amount, %(seconds)s
                FROM alerts AS a WHERE detector = 'model' AND payment_id = %(payment_id)s
                ON CONFLICT (analyst, payment_id) DO UPDATE SET analyst = EXCLUDED.analyst
                RETURNING decision, was_fraud, amount
                """,
                answer,
            ).fetchone()

    def practice_results(self, analyst: str) -> list[dict[str, Any]]:
        """How often an analyst was right, by what the page had shown."""
        with self._connection() as connection:
            return connection.execute(
                """
                SELECT shown, count(*) AS cases,
                    count(*) FILTER (WHERE (decision = 'fraud') = was_fraud) AS is_right,
                    count(*) FILTER (WHERE decision = 'fraud' AND NOT was_fraud) AS blocked,
                    count(*) FILTER (WHERE decision = 'genuine' AND was_fraud) AS missed,
                    coalesce(sum(amount) FILTER (WHERE decision = 'genuine' AND was_fraud), 0)
                        AS amount_missed,
                    percentile_cont(0.5) WITHIN GROUP (ORDER BY seconds) AS seconds
                FROM desk.practice WHERE analyst = %s GROUP BY shown
                """,
                [analyst],
            ).fetchall()


def _exists(connection: Connection, table: str) -> bool:
    row = connection.execute("SELECT to_regclass(%s) IS NOT NULL AS found", [table]).fetchone()
    return row["found"]


def _has_analysis(connection: Connection) -> bool:
    """False until the first run of the case analysis has created its tables."""
    return _exists(connection, "analysis.facts")
