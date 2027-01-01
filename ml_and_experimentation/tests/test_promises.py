"""What the simulator and the streams count on from each other."""

from data_synthesizer.settings import Settings
from fraud_prevention_pipeline.blocks import block

HOUR = 3_600_000


def test_the_rule_for_devices_waits_longer_than_a_payment_can_be_late() -> None:
    patience = block("card_testing").__globals__["PATIENCE"]
    assert Settings().max_lead_hours * HOUR < patience
