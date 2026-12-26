"""A dashboard for fraud analysts, and for whoever wants to see how the system decides."""

import sys
from importlib.util import find_spec
from pathlib import Path

# The features, the scorecard and the sentences come from the MageML project, so a page and
# a stream never disagree. The image has the project on PYTHONPATH. In the repository it is
# the folder next to this one.
if find_spec("fraud_prevention_pipeline") is None:
    sys.path.append(str(Path(__file__).resolve().parents[3]))
