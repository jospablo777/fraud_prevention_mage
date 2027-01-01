# Training and experiments

This project measures the real payments for the simulator, trains the scorecard on simulated days, and tests how far the results carry. Its commands run through `make` in the root folder.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/diagrams/training-dark.svg">
  <img alt="make train computes the features of 56 days, reviews the labels, trains three candidates, tests them on 14 days and exports a table of points. The scorecard goes to the stream, the two services, the web apps for analysts and the tests." src="../docs/images/diagrams/training-light.svg">
</picture>

| Command | What it does | Result |
| --- | --- | --- |
| `make calibrate` | downloads the [ULB data set](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud), measures it, and compares simulated payments with it | the simulator's `calibration.json`, three reports |
| `make train` | simulates 56 days, reviews the labels and trains the models | the scorecard and its eight versions, the second model, `model.json`, `example.json`, samples for the pipeline's tests |
| `make study` | repeats the test at other banks, with harder fraud, fewer features and an empty stream | `study.json` |
| `make tools` | measures what CatBoost's tools for interpretation cost, and compares what they say ([results](../docs/catboost.md)) | `catboost.json` |
| `make figures` | draws the charts of the documentation from the reports | `docs/images` |

## Start with the notebook

[from_payment_to_alert.ipynb](notebooks/from_payment_to_alert.ipynb) follows one card until a thief uses its number. It builds the features that give the thief away, fits a small scorecard and decides which payments deserve a review.

```bash
uv run --group notebook jupyter lab
```

## Files

| Where | What it holds |
| --- | --- |
| `src/fraud_ml/ulb.py`, `calibration.py`, `realism.py` | the real payments, what the simulator takes from them, and the comparison |
| `reference.py` | the same recipes trained on the real payments |
| `history.py` | simulated days as a table of features, truth and reports |
| `labels.py` | the review of the reports before the training |
| `recipes.py` | the three candidate models |
| `costs.py`, `evaluate.py` | the alert rule, and metrics with intervals |
| `train.py`, `export.py` | the training, and the scorecard as a JSON file |
| `checks.py` | the eight versions of the scorecard and the second model, and what their answers are worth |
| `tools.py` | CatBoost's tools for interpretation, compared on the second model |
| `study.py`, `example.py` | the experiments, and one card step by step |
| `reports/` | the results, as JSON. The numbers about the models in the documentation come from here |
| `experiments/original_generator.py` | the measurement of version 1's synthesizer, which needs SDV |

The features come from `observe` in the [pipeline](../fraud_prevention_pipeline/features.py), called payment by payment as in the stream. The training therefore has no second version of any feature.

## What to read next

- [Model card](../docs/model-card.md): results, labels, limits
- [How fraud is found](../docs/detection.md): features, points and alerts
- [The simulated bank](../docs/simulation.md): where the payments come from

## Tests

```bash
uv run pytest
```

They train small models on a bank with few cards, and take 15 seconds.
