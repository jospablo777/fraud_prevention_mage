"""Takes what PostgreSQL stores of each fraud report, and refuses a broken one.

MageML sends a message that raises an error here to the topic `refused-reports`, with the error in
the header `mage-error`, and the others go on.
"""

from fraud_prevention_pipeline.contracts import BrokenMessage, check_report

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer

COLUMNS = ("payment_id", "card_id", "amount", "reported_at")


@transformer
def check_reports(messages: list[dict], *args, **kwargs) -> list[dict]:
    reports = []
    for message in messages:
        report = message["data"]
        if not isinstance(report, dict):
            raise BrokenMessage("Not a JSON object")
        check_report(report)
        reports.append({name: report[name] for name in COLUMNS})
    return reports
