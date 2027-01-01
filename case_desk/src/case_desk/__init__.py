"""The desk of a fraud analyst: what a score says, what would change it, and the decision."""

import sys
from importlib.util import find_spec
from pathlib import Path

# The scorecard and the what-if questions come from the MageML project, and the frame of the
# pages from `web_kit`. The image has both on PYTHONPATH. In the repository they are the
# folders next to this one.
if find_spec("web_kit") is None:
    sys.path.append(str(Path(__file__).resolve().parents[3]))
