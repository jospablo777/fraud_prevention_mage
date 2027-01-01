"""Says which alerts are unusual payments, and which of their details are rare."""

import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.stores import as_json, database
from fraud_prevention_pipeline.usual import Usual

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def label_unusual(alerts: pd.DataFrame, *args, **kwargs) -> pd.DataFrame:
    """One row per alert. `unusual` is empty for an alert from before the days of the forest.

    In the first days of a bank every card is new. Compared with a later time, all payments of
    those days would be unusual.
    """
    with database() as connection:
        newest = connection.execute(
            "SELECT file, first_day, last_day FROM analysis.forests ORDER BY last_day DESC LIMIT 1"
        ).fetchone()
    if newest is None:
        return pd.DataFrame({"payment_id": alerts.payment_id, "unusual": None})
    usual = Usual.read(newest[0])
    scores = usual.score({name: alerts[name].to_numpy() for name in FEATURES})
    is_known = alerts.event_time >= pd.Timestamp(newest[1], tz="UTC")
    found = []
    for payment, score in zip(alerts[list(FEATURES)].to_dict("records"), scores, strict=True):
        label = bool(score > usual.limit)
        values = {name: None if pd.isna(value) else value for name, value in payment.items()}
        found.append(
            {
                "label": label,
                "rank": round(usual.rank(score), 5),
                "first_day": f"{newest[1]}",
                "last_day": f"{newest[2]}",
                "reasons": [
                    {
                        "feature": one.feature,
                        "share": round(one.share, 3),
                        "alone": one.alone,
                        **dict(
                            zip(
                                ("side", "rare"),
                                usual.at_least(one.feature, values[one.feature]),
                                strict=True,
                            )
                        ),
                    }
                    for one in (usual.reasons(values) if label else [])
                ],
            }
        )
    labels = pd.Series(map(as_json, found), index=alerts.index, dtype=object)
    return pd.DataFrame({"payment_id": alerts.payment_id, "unusual": labels.where(is_known, None)})


@test
def has_a_row_per_alert(labels: pd.DataFrame, *args) -> None:
    repeated = int(labels.payment_id.duplicated().sum())
    assert repeated == 0, f"{repeated} alerts come twice"
