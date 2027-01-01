"""Commands of the training code. `make` runs them in order."""

from __future__ import annotations

import argparse
from pathlib import Path

from fraud_ml import paths


def main() -> None:
    parser = argparse.ArgumentParser(prog="fraud-ml", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, text in (
        ("download", "fetch the real payments (151 MB)"),
        ("calibrate", "measure them for the simulator"),
        ("reference", "test the recipes on them"),
    ):
        command = commands.add_parser(name, help=text)
        command.add_argument("--data", type=Path, default=paths.DATA, help="path of the CSV file")
    commands.add_parser("compare", help="compare simulated payments with the real ones")
    commands.add_parser("train", help="train the scorecard on simulated days")
    commands.add_parser("study", help="repeat the test on other banks and harder fraud")
    commands.add_parser("tools", help="try CatBoost's tools for interpretation")
    commands.add_parser("example", help="follow one card into an attack, step by step")
    options = parser.parse_args()
    # Each command imports what it needs, so `download` works without the model libraries.
    match options.command:
        case "download":
            from fraud_ml.ulb import download

            download(options.data)
        case "calibrate":
            from fraud_ml.calibration import write

            write(options.data)
        case "reference":
            from fraud_ml.reference import reference

            reference(options.data)
        case "compare":
            from fraud_ml.realism import compare

            compare()
        case "train":
            from fraud_ml.train import train

            train()
        case "study":
            from fraud_ml.study import study

            study()
        case "tools":
            from fraud_ml.tools import tools

            tools()
        case "example":
            from fraud_ml.example import example

            example()


if __name__ == "__main__":
    main()
