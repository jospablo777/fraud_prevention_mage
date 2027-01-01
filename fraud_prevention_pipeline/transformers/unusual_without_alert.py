"""The most unusual payments of the newest day that the scorecard let pass.

An analyst who looks at a few of them each day sees what nobody asks about. Fraud of a new kind
has no reports yet, and the scorecard cannot know it. Most of these payments are genuine: at six
simulated banks 30 of 8,780 were fraud, nine times the share of the other payments without an
alert (`unusual` in benchmarks/results/cases.json).
"""

import pandas as pd

from fraud_prevention_pipeline.features import FEATURES
from fraud_prevention_pipeline.stores import SCORE, lake
from fraud_prevention_pipeline.usual import Usual

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

SHOWN = 10
SAME_REASON = 2  # of them at most, or all ten would tell the same story


@transformer
def unusual_without_alert(days: pd.DataFrame, fitted: dict, *args, **kwargs) -> dict:
    usual, day = Usual.read(fitted["file"]), days.day.max()
    payments = (
        lake()
        .execute(
            f"""
            SELECT payment_id, event_time, card_id, merchant_id, country, {SCORE},
                {", ".join(FEATURES)}
            FROM payments($day, $day)
            WHERE NOT is_alert
            ORDER BY event_time, payment_id
            """,
            {"day": day.date()},
        )
        .df()
    )
    payments["score"] = usual.score({name: payments[name].to_numpy() for name in FEATURES})
    labelled = payments[payments.score > usual.limit].sort_values("score", ascending=False)
    shown, told = [], dict[str, int]()
    for payment in labelled.drop_duplicates("card_id").itertuples():
        values = {name: getattr(payment, name) for name in FEATURES}
        values = {name: None if pd.isna(value) else value for name, value in values.items()}
        reasons = usual.reasons(values)
        first = reasons[0].feature if reasons else "combination"
        if told.get(first, 0) == SAME_REASON:
            continue
        told[first] = told.get(first, 0) + 1
        shown.append(
            {
                "payment_id": payment.payment_id,
                "event_time": payment.event_time.isoformat(),
                "card_id": payment.card_id,
                "merchant_id": payment.merchant_id,
                "country": payment.country,
                "probability": round(getattr(payment, SCORE), 6),
                "rank": round(usual.rank(payment.score), 5),
                "values": values,
                "reasons": [one.feature for one in reasons],
            }
        )
        if len(shown) == SHOWN:
            break
    return {
        "unusual_payments": {
            "day": f"{day.date()}",
            "payments": len(payments),
            "unusual": len(labelled),
            "shown": shown,
        }
    }


@test
def shows_a_card_once(found: dict, *args) -> None:
    cards = [one["card_id"] for one in found["unusual_payments"]["shown"]]
    assert len(set(cards)) == len(cards), f"{len(cards) - len(set(cards))} cards come twice"
