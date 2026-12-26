"""Measures real payments, trains the fraud model on simulated ones and evaluates both."""

import sys

from fraud_ml.paths import REPOSITORY

# The features and the scorecard live in the MageML project, which is not a package that uv
# could install. Importing them from there keeps training and the stream on the same code.
sys.path.append(str(REPOSITORY))
