<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/banner-dark.svg">
  <img alt="Fraud prevention in real time. Payments pass a scorecard, and the fraudulent ones turn orange and leave the flow." src="docs/images/banner-light.svg">
</picture>

[![CI](https://github.com/jospablo777/fraud_prevention_mage/actions/workflows/ci.yaml/badge.svg)](https://github.com/jospablo777/fraud_prevention_mage/actions/workflows/ci.yaml)
[![Python 3.12 to 3.14](https://img.shields.io/badge/python-3.12%20to%203.14-257de0)](docs/python-versions.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-00a884)](LICENSE)

The 20,000 cards of a simulated bank make 46,000 payments a day, and about 78 of them are fraud. This project scores every payment as it arrives and finds 79% of the fraud. Each alert comes with its reasons and waits in a queue for an analyst.

It is a small version of what a bank runs, to play with and to learn from. One command starts the simulated bank, Kafka, the [MageML](https://github.com/jospablo777/mage-ml) streams, a Delta table, PostgreSQL, a live dashboard, a desk where analysts decide about cases, and a monitor that judges the model every day.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/screenshots/overview-dark.png">
  <img alt="The overview page of the dashboard: payments and alerts of the last day by hour, maps of the alerts, and the open cases to look at first." src="docs/images/screenshots/overview-light.png">
</picture>

A simulated Monday on the overview page. At three in the morning a bot tries stolen cards from one device, and the alerts rise from about 5 an hour to 53.

## Start it

You need Docker with 4 GB of memory.

```bash
git clone https://github.com/jospablo777/fraud_prevention_mage.git
cd fraud_prevention_mage
make up   # or: docker compose up --build --detach --wait
```

Then open one of its three apps:

| Address | What you find |
| --- | --- |
| http://127.0.0.1:8501 | the dashboard: payments, alerts and streams, live |
| http://127.0.0.1:8503 | the Case desk: one alert after the other, with everything that helps to decide |
| http://127.0.0.1:8502 | Model watch: is the model still right, and a lab to make it wrong |

The first start publishes six weeks of payments, so that the system knows its cards. After about 90 seconds the live payments begin, and a day passes in 24 minutes. The other two apps have their first results two to three minutes later.

Things to try:

- Open the first case in the Case desk. Read why it was flagged, ask what would change the score, look at what the card did before and after, and decide. Hours later the cardholder may report it, and you see whether you were right.
- Practice on closed cases, and see if the score and its reasons make you right more often than the facts alone.
- Change the bank on the page Changes of Model watch. Let prices rise, a payment page forget a field, or thieves learn from their victims, and see how many days pass until the monitor names it.
- Kill the scoring service with `docker compose kill -s KILL scoring`, start it with `make up`, and run `make check`. It computes what the stores must hold and compares every row.

`make down` stops everything and keeps the data. `make clean` removes the data and the images too.

Three tutorials of 15 minutes lead through it:

- [Work a case](docs/tutorials/work-a-case.md): two payments look the same to the model. One is a theft, and you find out which.
- [Explore the streaming pipelines](docs/tutorials/pipelines.md) in the MageML editor, and run them on samples.
- [Follow a payment through the system](docs/tutorials/follow-a-payment.md): Kafka, the live streams, PostgreSQL and the Delta table.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/diagrams/system-dark.svg">
  <img alt="A simulated bank sends payments and reports to Kafka. One MageML service with five streams scores them and writes to Delta Lake and PostgreSQL. A second one compares each day with the test of the scorecard, and a third one compares each alert with other models and old cases. Analysts decide in the Case desk, the dashboard shows the bank live, and Model watch shows the verdicts and changes the bank." src="docs/images/diagrams/system-light.svg">
</picture>

A payment says little by itself. The stream remembers the past of each card: its usual amounts, its shops, its devices, the countries it has been to. It compares the payment with that past and looks up points for each difference in a table, the scorecard. Their sum gives the probability of fraud. The points also explain it: each feature raises or lowers the probability by a number of percentage points.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/diagrams/payment-dark.svg">
  <img alt="A payment of 866.03 euros is compared with 46 earlier payments of its card. Red bars show which features raise the probability of fraud and a green one what lowers it. The result is 99.9%, and an alert follows." src="docs/images/diagrams/payment-light.svg">
</picture>

## A desk for the analyst

The work on a case begins with a probability. An analyst also has to know what speaks for fraud and what against it, what the card did before and after, and how such cases ended. The Case desk has all of it on one page per alert.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/screenshots/desk-case-dark.png">
  <img alt="A case in the Case desk. On the left the open cases, the red ones first. On the right a payment of €1,224 with a score of 82%, the answers of five other checks, and the reasons as red and green bars from one line." src="docs/images/screenshots/desk-case-light.png">
</picture>

The bars are exact. They add up to the score, in percentage points. An isolation forest says if a payment is unusual, which is another question than fraud: nine of ten unusual payments are genuine. A second model and the eight models whose mean is the scorecard say if they agree, and the 20 closest closed cases show how such payments ended. "What if" computes the score of a changed payment, and names the smallest change that leads to another level.

[From a score to a decision](docs/interpretation.md) has the research behind each part, and what it was worth in a study with six simulated banks.

## Monitoring, and a lab to learn it

A model learns from old payments and then meets new ones. A second MageML service compares every day with the days on which the scorecard was tested. It uses [NannyML](https://github.com/NannyML/nannyml), [Evidently](https://github.com/evidentlyai/evidently), [River](https://github.com/online-ml/river) and [ruptures](https://github.com/deepcharles/ruptures), and a test of its own for reports that arrive over weeks. The web app Model watch says in one sentence what is wrong, since when, and what to do.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/screenshots/watch-overview-dark.png">
  <img alt="The overview of Model watch. The scorecard finds 32% of the reported fraud, and 70% is usual. The data, the inputs and the scores are as usual, so three of four questions are gray and the fourth is red. A grid shows the state of every day." src="docs/images/screenshots/watch-overview-light.png">
</picture>

These thieves have learned to copy the habits of their victims. No input moved, and only the reports of the cardholders tell that the thefts go unseen.

You cause such problems yourself. Twelve changes are ready: [data drift, concept drift, label shift](docs/monitoring.md#what-can-go-wrong), broken data and trouble with the reports. Start them with the mouse or with a file, or take one of nine lessons with a task and an answer:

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
| [From a score to a decision](docs/interpretation.md) | what helps an analyst and what does not, with 40 sources |
| [CatBoost's tools](docs/catboost.md) | what they cost, what they say about one model, and where they disagree |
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
| Alerts of the scorecard | 165 a day among 47,000 payments, 36% of them right |
| Average precision, which is 1 if every fraud ranks above every honest payment | 0.802, with 0.803 for boosted trees and 0.680 for logistic regression |
| From a payment to its score | 44 ms in the median, 61 ms for 99% |
| Speed | 25,160 payments per second with one scoring service on 6 processors |
| After killing four containers, one after the other | no payment lost, none counted twice |
| A medium score, with a second opinion | 77% are fraud if the second model says high, 8% if it says low |
| Monitor on 336 calm days | 1 finding without a reason |
| Monitor on twelve changes at full strength, at six banks | seven are named on their first day, the others within four days |

The [model card](docs/model-card.md), the [benchmarks](benchmarks/README.md), [the study of the monitor](docs/monitoring.md#how-well-it-works) and that of [the Case desk](docs/interpretation.md) say how each number was measured.

The payments are simulated, and so are these results. The simulator is calibrated on two days of real card payments: their hours, amounts, bursts, and the pace of 306 real attacks. Its fraud is set to be as hard to rank as the real one. [What it cannot tell you](docs/simulation.md#what-it-cannot-tell-you) lists the limits.

## What is in the repository

| Folder | What it holds |
| --- | --- |
| [data_synthesizer](data_synthesizer) | the simulated bank, a FastAPI service |
| [fraud_prevention_pipeline](fraud_prevention_pipeline) | the MageML project: streams, features, scorecard, monitoring, case analysis |
| [risk_viewer](risk_viewer) | the dashboard, in Streamlit |
| [case_desk](case_desk) | the web app for analysts, in FastAPI and Preact |
| [model_watch](model_watch) | the web app of the monitor and the lab, made with the same tools |
| [web_kit](web_kit) | the colors, controls and charts of both |
| [ml_and_experimentation](ml_and_experimentation) | calibration, training, experiments, the notebook |
| [benchmarks](benchmarks) | measurements, and the check of every stored row |
| [scenarios](scenarios) | nine lessons, as files that you can change |
| [contracts](contracts) | JSON Schemas of the messages and of a scenario |
| [infra](infra) | Kafka topics and the PostgreSQL schema |
| [docs](docs) | the pages above, and the code that draws their figures |

Each of the six Python projects has its own environment, managed by [uv](https://docs.astral.sh/uv/). `make` lists the commands, for example `make test` and `make train`.

## Credits

- The real payments behind the calibration come from the [Credit Card Fraud Detection](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud) data set by Worldline and the Machine Learning Group of the ULB, under the [Open Database License 1.0](https://opendatacommons.org/licenses/odbl/1-0/). See A. Dal Pozzolo, O. Caelen, R. A. Johnson and G. Bontempi, "Calibrating Probability with Undersampling for Unbalanced Classification", IEEE CIDM, 2015. `calibration.json` contains parts of it and stays under that license.
- The papers, books and guides behind the design are listed at the end of each page, the longest lists in [From a score to a decision](docs/interpretation.md#references), [Monitoring](docs/monitoring.md#references), [The monitoring lab](docs/monitoring-lab.md#references) and [Decisions](docs/decisions.md#references).
- The web apps use [Preact](https://preactjs.com), [htm](https://github.com/developit/htm) and the typeface [Inter](https://rsms.me/inter/). [Versions and licenses](web_kit/README.md#files-of-other-people).
- The symbols in the figures are [Phosphor Icons](https://phosphoricons.com), the logos come from [Devicon](https://devicon.dev) and the MageML project. [Sources and licenses](docs/figures/icons/README.md).
- The coastlines on the map are from [Natural Earth](https://www.naturalearthdata.com), public domain.

The code is available under the [MIT license](LICENSE).
