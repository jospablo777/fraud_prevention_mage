"""What goes wrong between a shop and the bank: the payment is right and its message is not.

Sources:
  Breck et al. (2019), Data Validation for Machine Learning, on a change of the code that loses
      a feature, https://mlsys.org/Conferences/2019/doc/2019/167.pdf
  Schelter et al. (2018), Automating Large-Scale Data Quality Verification, on the checks that
      find such faults, https://www.vldb.org/pvldb/vol11/p1781-schelter.pdf
"""

from __future__ import annotations

from dataclasses import replace

import numpy as np

from data_synthesizer.chance import Purpose, fixed
from data_synthesizer.changes import Levels
from data_synthesizer.payments import NO_DEVICE, Payments

# At full strength: the share of the shops whose payment page loses the device, and of those
# that send cents.
SHOPS_WITHOUT_DEVICES = 0.8
SHOPS_IN_CENTS = 0.1


def as_sent(payments: Payments, levels: Levels, seed: int) -> Payments:
    """The payments as their messages tell them. A shop is broken for all of them or for none."""
    if levels.missing_devices:
        share = SHOPS_WITHOUT_DEVICES * levels.missing_devices
        lost = fixed(seed, Purpose.CHANGES, 0, payments.merchant) < share
        device = np.where(lost, np.uint64(NO_DEVICE), payments.device)
        payments = replace(payments, device=device)
    if levels.amounts_in_cents:
        share = SHOPS_IN_CENTS * levels.amounts_in_cents
        wrong = fixed(seed, Purpose.CHANGES, 1, payments.merchant) < share
        payments = replace(payments, cents=np.where(wrong, payments.cents * 100, payments.cents))
    return payments
