"""Where the training code reads and writes inside the repository."""

from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[3]
DATA = REPOSITORY / "data_synthesizer/original_data/creditcard.csv"
CALIBRATION = REPOSITORY / "data_synthesizer/src/data_synthesizer/calibration.json"
PIPELINE = REPOSITORY / "fraud_prevention_pipeline"
SCORECARD = PIPELINE / "models/scorecard.json"
VERSIONS = PIPELINE / "models/versions.npz"
SECOND_OPINION = PIPELINE / "models/second_opinion.cbm"
CHECKS = PIPELINE / "models/checks.json"
PAYMENTS = PIPELINE / "pipelines/score_payments/samples/payments.jsonl"
DEVICES = PIPELINE / "pipelines/detect_card_testing/samples/devices.jsonl"
GOLDEN = PIPELINE / "tests/golden.json"
REPORTS = REPOSITORY / "ml_and_experimentation/reports"
