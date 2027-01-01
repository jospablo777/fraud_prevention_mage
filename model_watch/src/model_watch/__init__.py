"""Shows the results of the monitoring service, and the simulated bank behind them."""

import sys
from importlib.util import find_spec
from pathlib import Path

# Both web apps share `web_kit`. The image has it on PYTHONPATH. In the repository it is the
# folder next to this one.
if find_spec("web_kit") is None:
    sys.path.append(str(Path(__file__).resolve().parents[3]))
