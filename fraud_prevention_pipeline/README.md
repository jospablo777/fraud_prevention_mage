# Fraud prevention pipeline

A [MageML](https://github.com/jospablo777/mage-ml) project with three services. [Components](../docs/components.md#the-scoring-service) looks inside each of them.

`fraud-scoring` has five streams and a schedule. It scores payments, finds card testing and stores the results. [Architecture](../docs/architecture.md) explains how the streams work together, and [How fraud is found](../docs/detection.md) what they compute.

| Pipeline | What it does |
| --- | --- |
| `score_payments` | compares each payment with the past of its card, scores it and explains the alerts |
| `detect_card_testing` | finds devices that pay with many cards within an hour |
| `archive_scores` | appends every scored payment to a Delta table |
| `store_alerts` | writes alerts to PostgreSQL |
| `store_reports` | checks fraud reports and writes them to PostgreSQL |
| `maintain_lake` | every ten minutes, drops old days and merges small files |

`model-monitoring` compares every day with the days on which the scorecard was tested. It has four pipelines, and three of them look every minute whether there is work to do. [Monitoring](../docs/monitoring.md) explains how they judge a day.

| Pipeline | What it does |
| --- | --- |
| `set_reference` | notes what is usual on the test days, once for each scorecard, and fits the monitors |
| `judge_days` | measures a day in six ways, names the cause of a problem and tells people |
| `watch_hours` | looks for a sudden change within the day, and for its end |
| `report_day` | makes Evidently's report on a day, on request |

`case-analysis` prepares what the [Case desk](../case_desk) shows beside a score. Its four pipelines look every minute whether there is work to do. [From a score to a decision](../docs/interpretation.md) explains the methods.

| Pipeline | What it does |
| --- | --- |
| `explain_cases` | asks the other models and the closed cases about each new alert |
| `learn_usual` | learns after each day which payments are usual and which are rare |
| `find_patterns` | groups the reported fraud of the last four weeks, counts how alerts of each group ended, and suggests rules that find it |
| `describe_model` | counts how the closed alerts ended and measures what the scorecard relies on |

## Open it in the MageML editor

```bash
make editor   # in the root folder
```

The editor opens at http://localhost:6789. Sign in as `admin@admin.com` with the password `admin`, and change it in the settings. Each pipeline shows its blocks as a graph:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/screenshots/editor-dark.png">
  <img alt="The pipeline score_payments in the MageML editor, with its blocks as a graph" src="../docs/images/screenshots/editor-light.png">
</picture>

[Explore the streaming pipelines](../docs/tutorials/pipelines.md) is a tutorial for the editor. To see the streams at work, start the whole system with `make up` in the root folder.

## Run the streams on samples

`pipelines/*/samples` have whole histories of a few cards, and two hours around a bot. MageML runs them through the blocks without Kafka and prints what comes out:

```bash
uv run mage service test fraud-scoring --project "$PWD"
```

The Docker build does the same before it exports the service, so an image exists only if its blocks work.

## Files

| Where | What it holds |
| --- | --- |
| `data_loaders/`, `transformers/`, `data_exporters/` | the blocks of all services |
| `conditionals/` | the blocks that end a run of the monitoring or the analysis if it has nothing to do |
| `custom/maintain_lake.py`, `lake.py` | the housekeeping of the Delta table |
| `contracts.py` | what a payment and a fraud report must look like to get through |
| `features.py` | the profile of a card and the 17 features |
| `scorecard.py`, `models/scorecard.json` | the model, and the code that reads it |
| `explanations.py`, `risk.py` | sentences for the reasons of an alert, and the three levels of a score |
| `usual.py`, `patterns.py`, `rules.py`, `whatif.py` | rare payments, groups of fraud, rules, and scores of changed payments. The Case desk uses most of them too |
| `second_opinion.py` | the boosted trees that an analyst can ask about an alert |
| `stores.py` | how the monitoring and the analysis read the lake and the database |
| `monitoring.py`, `analysis.py` | what the blocks of each of these two services share, such as their tables |
| `services/` | what the three exported services contain |
| `Dockerfile` | tests the scoring on its samples, exports the services and packs an image for each |
| `blocks.py` | runs a block or a pipeline from its files, for tests and measurements |

## Tests

```bash
uv run pytest
```

MageML runs the `@test` functions of the scheduled pipelines after each run. In a stream it runs them on the samples only, and they see nothing but the result of a block. The tests in `tests/` also choose the state, the timers and the order of the messages. `test_samples.py` replays the samples and compares every feature and every probability with those that the training computed. In `test_contracts.py`, Hypothesis makes up messages and looks for one that stops a stream.

`test_monitoring.py` runs the pipelines of the monitoring on simulated days with a change and reads the verdicts, and `test_analysis.py` those of the case analysis. Both need a PostgreSQL, which `make test-postgres` in the root folder starts.

## Python version

The images use Python 3.12, because NannyML supports no newer version yet. The scoring also runs on 3.13 and 3.14. [Python versions](../docs/python-versions.md) has the measurements.
