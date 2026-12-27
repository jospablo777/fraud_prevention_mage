# Fraud prevention pipeline

A [MageML](https://github.com/jospablo777/mage-ml) project with five streams and a schedule. It scores payments, finds card testing and stores the results. [Architecture](../docs/architecture.md) explains how the streams work together, and [How fraud is found](../docs/detection.md) what they compute.

| Pipeline | What it does |
| --- | --- |
| `score_payments` | compares each payment with the past of its card, scores it and explains the alerts |
| `detect_card_testing` | finds devices that pay with many cards within an hour |
| `archive_scores` | appends every scored payment to a Delta table |
| `store_alerts`, `store_reports` | write alerts and fraud reports to PostgreSQL |
| `maintain_lake` | every ten minutes, drops old days and merges small files |

## Open it in the MageML editor

```bash
make editor   # in the root folder
```

The editor opens at http://localhost:6789. Sign in as `admin@admin.com` with the password `admin`, and change it in the settings. Each pipeline shows its blocks as a graph:

![The pipeline score_payments in the MageML editor, with its blocks as a graph](../docs/images/screenshots/editor.png)

[Explore the streaming pipelines](../docs/tutorials/pipelines.md) is a tutorial for the editor. To see the streams at work, start the whole system with `make up` in the root folder.

## Run the streams on samples

`samples/` has whole histories of a few cards, and two hours around a bot. MageML runs them through the blocks without Kafka and prints what comes out:

```bash
uv run mage service test fraud-scoring --project "$PWD"
```

The Docker build does the same before it exports the service, so an image exists only if its blocks work.

## Files

| Where | What it holds |
| --- | --- |
| `data_loaders/`, `transformers/`, `data_exporters/` | the blocks of the streams |
| `custom/maintain_lake.py`, `lake.py` | the housekeeping of the Delta table |
| `features.py` | the profile of a card and the 17 features |
| `scorecard.py`, `models/scorecard.json` | the model, and the code that reads it |
| `explanations.py` | sentences for the reasons of an alert |
| `services/fraud-scoring/` | what the exported service contains |
| `Dockerfile` | tests, exports and packs the service |

## Tests

```bash
uv run pytest
```

MageML runs the `@test` functions of `maintain_lake` after each run. In a stream it runs them on the samples only, and they see nothing but the result of a block. The tests in `tests/` also choose the state, the timers and the order of the messages. `test_samples.py` replays the samples and compares every feature and every probability with those that the training computed.

## Python version

The project runs on Python 3.12, 3.13 and 3.14. The image uses 3.14, for the [reasons measured here](../docs/python-versions.md).
