# /// script
# requires-python = "==3.12.*"
# # Versions of the original lock file. A newer SDV cannot read its pickle.
# dependencies = [
#     "catboost==1.2.8",
#     "copulas==0.12.3",
#     "numpy==2.3.4",
#     "pandas==2.3.3",
#     "rdt==1.18.2",
#     "scikit-learn==1.7.2",
#     "sdv==1.28.0",
# ]
# ///
"""Measures version 1 of the generator with version 1 of the model.

Both files left the repository with version 2. This script reads them from git history,
draws 10,000 synthetic payments per class and compares them with the data set:

    uv run experiments/original_generator.py
"""

import json
import subprocess
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
from catboost import CatBoostClassifier
from sdv.sampling import Condition
from sdv.utils import load_synthesizer

VERSION_1 = "6873bd6"
ROWS = 10_000
CUTOFFS = (0.05, 0.1, 0.2, 0.3, 0.5)
COMPARED = ("V4", "V10", "V14", "Amount")
REPOSITORY = Path(__file__).resolve().parents[2]


def from_history(path: str, folder: Path) -> Path:
    """Write a file of version 1 to `folder`."""
    show = ["git", "show", f"{VERSION_1}:{path}"]
    content = subprocess.run(show, cwd=REPOSITORY, capture_output=True, check=True).stdout
    target = folder / Path(path).name
    target.write_bytes(content)
    return target


def main() -> None:
    with tempfile.TemporaryDirectory() as folder:
        synthesizer = load_synthesizer(
            str(from_history("data_synthesizer/artifacts/creditcard_fraud_gc.pkl", Path(folder)))
        )
        model = CatBoostClassifier().load_model(
            from_history("fraud_prevention_pipeline/ml_artifacts/catboost_fraud.cbm", Path(folder))
        )
    synthetic = {
        name: synthesizer.sample_from_conditions([Condition({"Class": label}, num_rows=ROWS)])
        for name, label in (("genuine", 0), ("fraud", 1))
    }
    data = pd.read_csv(REPOSITORY / "data_synthesizer/original_data/creditcard.csv")
    data = data.drop_duplicates()
    real = {name: data[data["Class"] == label] for name, label in (("genuine", 0), ("fraud", 1))}

    report: dict[str, object] = {"version": VERSION_1, "synthetic_rows_per_class": ROWS}
    for name in ("genuine", "fraud"):
        report[name] = {}
        for source, rows in (("real", real[name]), ("synthetic", synthetic[name])):
            probability = model.predict_proba(rows[model.feature_names_])[:, 1]
            report[name][source] = {
                "rows": len(rows),
                "share_above": {str(c): round(float((probability > c).mean()), 6) for c in CUTOFFS},
                "percentiles": {
                    feature.lower(): np.percentile(rows[feature], range(1, 100)).round(4).tolist()
                    for feature in COMPARED
                },
            }
    target = REPOSITORY / "ml_and_experimentation/reports/original_generator.json"
    target.write_text(json.dumps(report, indent=2) + "\n")
    for name in ("genuine", "fraud"):
        for source in ("real", "synthetic"):
            part = report[name][source]
            print(name, source, part["rows"], part["share_above"], part["percentiles"]["v14"][49])


if __name__ == "__main__":
    main()
