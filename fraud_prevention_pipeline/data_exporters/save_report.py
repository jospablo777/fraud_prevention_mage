"""Keeps the report of a day. Compressed, its five megabytes take one."""

import gzip

from fraud_prevention_pipeline.monitoring import database

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

KEEP = 10  # reports


@data_exporter
def save_report(report: dict, *args, **kwargs) -> None:
    page = gzip.compress(report["html"].encode(), compresslevel=6)
    with database() as connection:
        connection.execute(
            "INSERT INTO monitoring.reports (day, html) VALUES (%s, %s)"
            " ON CONFLICT (day) DO UPDATE SET html = excluded.html, made_at = now()",
            [report["day"], page],
        )
        connection.execute(
            "DELETE FROM monitoring.reports WHERE day NOT IN"
            " (SELECT day FROM monitoring.reports ORDER BY made_at DESC LIMIT %s)",
            [KEEP],
        )
    print(f"{report['day']}: {len(page):,} bytes")
