<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/banner-dark.svg">
  <img alt="Fraud prevention in real time. Payments pass a scorecard, and the fraudulent ones turn orange and leave the flow." src="docs/images/banner-light.svg">
</picture>

[![CI](https://github.com/jospablo777/fraud_prevention_mage/actions/workflows/ci.yaml/badge.svg)](https://github.com/jospablo777/fraud_prevention_mage/actions/workflows/ci.yaml)
[![Python 3.12 to 3.14](https://img.shields.io/badge/python-3.12%20to%203.14-257de0)](docs/python-versions.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-00a884)](LICENSE)

The 20,000 cards of a simulated bank make 46,000 payments a day, and about 78 of them are fraud. This project scores every payment as it arrives and finds 79% of the fraud. Each alert comes with its reasons and waits in a queue for an analyst.

It is a small version of what a bank runs, to play with and to learn from. One command starts the simulated bank, Kafka, the [MageML](https://github.com/jospablo777/mage-ml) streams, a Delta table, PostgreSQL, a dashboard for analysts, and a monitor that judges the model every day.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/screenshots/overview-dark.png">
  <img alt="The overview page of the dashboard: payments and alerts of the last day by hour, maps of the alerts, and the open cases with the largest expected loss." src="docs/images/screenshots/overview-light.png">
</picture>

A simulated Monday on the overview page. At six in the morning stolen card numbers come into use, and the alerts rise from about 5 an hour to 79.

## Start it

You need Docker with 4 GB of memory.

```bash
git clone https://github.com/jospablo777/fraud_prevention_mage.git
cd fraud_prevention_mage
make up   # or: docker compose up --build --detach --wait
```

Open the dashboard at http://127.0.0.1:8501 and the monitor at http://127.0.0.1:8502. The first start publishes six weeks of payments, so that the system knows its cards. After about 90 seconds the live payments begin, and a day passes in 24 minutes. The monitor has its first verdicts two minutes later.

Things to try:

- Pick a payment in the review queue, read what raised its probability and call it fraud or genuine. Hours later the cardholder may report it, and you see whether you were right.
- Change the bank on the page Changes of the monitor. Let prices rise, a payment page forget a field, or thieves learn from their victims, and see how many days pass until the monitor names it.
- Invent a payment on the page How it decides, and watch each value raise or lower the probability.
- Kill the scoring service with `docker compose kill -s KILL scoring`, start it with `make up`, and run `make check`. It computes what the stores must hold and compares every row.

`make down` stops everything and keeps the data. `make clean` removes the data and the images too.

Two tutorials of 15 minutes show the parts behind the pages:

- [Explore the streaming pipelines](docs/tutorials/pipelines.md) in the MageML editor, and run them on samples.
- [Follow a payment through the system](docs/tutorials/follow-a-payment.md): Kafka, the live streams, PostgreSQL and the Delta table.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/diagrams/system-dark.svg">
  <img alt="A simulated bank sends payments and reports to Kafka. One MageML service with five streams scores them and writes to Delta Lake and PostgreSQL. A second one compares each day with the test of the scorecard. Analysts work in a dashboard, and Model watch shows the verdicts and changes the bank." src="docs/images/diagrams/system-light.svg">
</picture>

A payment says little by itself. The stream remembers the past of each card: its usual amounts, its shops, its devices, the countries it has been to. It compares the payment with that past and looks up points for each difference. Their sum gives the probability of fraud. The points also explain it: each feature raises or lowers the probability by a number of percentage points.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/diagrams/payment-dark.svg">
  <img alt="A payment of 866.03 euros is compared with 46 earlier payments of its card. Red bars show which features raise the probability of fraud and a green one what lowers it. The result is 99.9%, and an alert follows." src="docs/images/diagrams/payment-light.svg">
</picture>

## Monitoring, and a lab to learn it

A model learns from old payments and then meets new ones. A second MageML service compares every day with the days on which the scorecard was tested. It uses [NannyML](https://github.com/NannyML/nannyml), [Evidently](https://github.com/evidentlyai/evidently), [River](https://github.com/online-ml/river) and [ruptures](https://github.com/deepcharles/ruptures), and a test of its own for reports that arrive over weeks. The web app Model watch says in one sentence what is wrong, since when, and what to do.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/screenshots/watch-overview-dark.png">
  <img alt="The overview of Model watch. The scorecard finds 32% of the reported fraud, and 67% is usual. The data, the inputs and the scores are as usual, so three of four questions are gray and the fourth is red. A grid shows the state of every day." src="docs/images/screenshots/watch-overview-light.png">
</picture>

These thieves have learned to copy the habits of their victims. No input moved, and only the reports of the cardholders tell that the thefts go unseen.

You cause such problems yourself. Twelve changes are ready: data drift, concept drift, label shift, broken data and trouble with the reports. Start them with the mouse or with a file, or take one of nine lessons with a task and an answer:

```bash
make scenario FILE=scenarios/05-fraudsters-learn.yaml
```

[The monitoring lab](docs/monitoring-lab.md) begins with a first lesson, and [Monitoring](docs/monitoring.md) explains how a day is judged. Both list the research and the tools they build on.

## Read more

| Read | to find out |
| --- | --- |
| [The simulated bank](docs/simulation.md) | how the payments are made, and what was measured on real ones |
| [How fraud is found](docs/detection.md) | the features, the scorecard, the rule for bots, and what they miss |
| [Model card](docs/model-card.md) | results, labels, the first days of a stream, limits |
| [Architecture](docs/architecture.md) | how the parts work together, exactly-once delivery, and what happens when something breaks |
| [Components](docs/components.md) | what is inside each part, what it reads, writes and keeps |
| [Monitoring](docs/monitoring.md) | what is measured, how a cause is named, how fast and how reliable it is |
| [The monitoring lab](docs/monitoring-lab.md) | lessons, the format of a scenario file, twelve changes with their sources |
| [Decisions](docs/decisions.md) | why it is built this way, and what was left out |
| [Operations](docs/operations.md) | settings, commands, releases, troubleshooting |
| [Benchmarks](benchmarks/README.md) | speed, memory and crashes, also against version 1 |
| [From a payment to an alert](ml_and_experimentation/notebooks/from_payment_to_alert.ipynb) | the ideas in a notebook of one minute |

## Results

| Measured | Result |
| --- | --- |
| Fraud found on 14 test days | 79% of the payments and 90% of the euros |
| Alerts | 165 a day among 46,000 payments, 36% of them right |
| Average precision | 0.802, with 0.803 for boosted trees and 0.680 for logistic regression |
| From a payment to its score | 45 ms in the median, 63 ms for 99% |
| Speed | 24,199 payments per second with one scoring service on 6 processors |
| After killing four containers, one after the other | no payment lost, none counted twice |
| Monitor on 504 calm days | 2 findings without a reason |
| Monitor on twelve changes at full strength, at six banks | eight are named on their first day, the others within six days |

The [model card](docs/model-card.md), the [benchmarks](benchmarks/README.md) and [the study of the monitor](docs/monitoring.md#how-well-it-works) say how each number was measured.

The payments are simulated, and so are these results. The simulator is calibrated on two days of real card payments: their hours, amounts, bursts, and the pace of 306 real attacks. Its fraud is set to be as hard to rank as the real one. [What it cannot tell you](docs/simulation.md#what-it-cannot-tell-you) lists the limits.

## What is in the repository

| Folder | What it holds |
| --- | --- |
| [data_synthesizer](data_synthesizer) | the simulated bank, a FastAPI service |
| [fraud_prevention_pipeline](fraud_prevention_pipeline) | the MageML project: streams, features, scorecard, monitoring |
| [risk_viewer](risk_viewer) | the dashboard, in Streamlit |
| [model_watch](model_watch) | the web app of the monitor and the lab, in FastAPI and Preact |
| [web_kit](web_kit) | its colors, controls and charts |
| [ml_and_experimentation](ml_and_experimentation) | calibration, training, experiments, the notebook |
| [benchmarks](benchmarks) | measurements, and the check of every stored row |
| [scenarios](scenarios) | nine lessons, as files that you can change |
| [contracts](contracts) | JSON Schemas of the messages and of a scenario |
| [infra](infra) | Kafka topics and the PostgreSQL schema |
| [docs](docs) | the pages above, and the code that draws their figures |

Each of the five Python projects has its own environment, managed by [uv](https://docs.astral.sh/uv/). `make` lists the commands, for example `make test` and `make train`.

## Credits

- The real payments behind the calibration come from the [Credit Card Fraud Detection](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud) data set by Worldline and the Machine Learning Group of the ULB, under the [Open Database License 1.0](https://opendatacommons.org/licenses/odbl/1-0/). See A. Dal Pozzolo, O. Caelen, R. A. Johnson and G. Bontempi, "Calibrating Probability with Undersampling for Unbalanced Classification", IEEE CIDM, 2015. `calibration.json` contains parts of it and stays under that licence.
- The papers, books and guides behind the monitoring, the lab and the design are listed at the end of [Monitoring](docs/monitoring.md#references), [The monitoring lab](docs/monitoring-lab.md#references), [Decisions](docs/decisions.md#references) and [Components](docs/components.md#references).
- The web app uses [Preact](https://preactjs.com), [htm](https://github.com/developit/htm) and the typeface [Inter](https://rsms.me/inter/). [Versions and licences](web_kit/README.md#files-of-other-people).
- The symbols in the figures are [Phosphor Icons](https://phosphoricons.com), the logos come from [Devicon](https://devicon.dev) and the MageML project. [Sources and licences](docs/figures/icons/README.md).
- The coastlines on the map are from [Natural Earth](https://www.naturalearthdata.com), public domain.

The code is available under the [MIT licence](LICENSE).
