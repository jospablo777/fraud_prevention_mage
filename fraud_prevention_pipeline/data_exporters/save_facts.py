"""Writes what a daily pipeline found out, one row per subject."""

import pandas as pd

from fraud_prevention_pipeline.stores import as_json, database

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def save_facts(days: pd.DataFrame, *findings: dict | None, **kwargs) -> None:
    """Each block before this one hands over its content by subject.

    All rows change in one transaction. `days_to_learn` looks at one of them, so a run that dies
    before it is repeated as a whole.
    """
    first, last = days.day.min().date(), days.day.max().date()
    facts = {name: content for found in findings if found for name, content in found.items()}
    with database() as connection, connection.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO analysis.facts (name, first_day, last_day, content)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (name) DO UPDATE SET first_day = excluded.first_day,
                last_day = excluded.last_day, content = excluded.content, made_at = now()
            """,
            [(name, first, last, as_json(content)) for name, content in facts.items()],
        )
    print(f"{', '.join(facts)} from {first} to {last}")
