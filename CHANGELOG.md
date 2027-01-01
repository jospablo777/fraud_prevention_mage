# Changelog

## 2.1.0 (January 2027)

A running system of version 2.0 keeps its data with `make up`. The monitoring then judges the days that it finds, and the case analysis explains the open alerts. The rule against bots starts without its memory of the last day.

The monitoring

- A second MageML service compares every day with the days on which the scorecard was tested, with NannyML, Evidently, River and ruptures. It names one cause for each problem, says since when it lasts, and tells people once.
- A test for reports of fraud says on the first evening whether fewer frauds are found than usual, although most reports are still missing by then.
- Six signals are watched from hour to hour. A message goes out four or five hours after a field breaks, and another one when its values are back at their usual level.
- `make bench-monitor` measures how fast and how reliable all this is: twelve banks, twelve changes, and 336 calm days with one finding.

Model watch

- A web app of its own shows the verdicts at http://127.0.0.1:8502, with the measurements behind them and what to do. It works with the keyboard, on a phone, and in a light and a dark theme.

The lab

- The simulated bank can change: twelve kinds of data drift, concept drift, label shift, broken data and trouble with reports, each at any strength and in four shapes.
- A YAML file or the pages of Model watch start the changes. Nine lessons have a task and an answer. In a mystery you find out yourself what changed.
- The page of the bank shows how a day is made, and what a change would do to it before it starts.
- What became of every theft stands next to what the monitoring said.

The Case desk

- A web app for analysts at http://127.0.0.1:8503 shows which case comes first, why it was flagged and what would change the score. The decision keeps what the analyst saw.
- A third MageML service answers five more questions about each alert: whether it is unusual (an isolation forest), what a second model says, what the eight versions of the scorecard say, how similar cases ended, and which kind of fraud it resembles.
- "What if" has five tools. Details that depend on a changed one move along, so each payment that it asks about could exist.
- More pages show the kinds of fraud, test a rule on all stored payments, explain the model, and measure on closed cases whether the reasons help.
- `make bench-cases` measures at six banks what this adds to a score, and `make tools` what CatBoost's tools for interpretation cost and say.

The dashboard

- The review queue begins with the red cases, and inside a color with the largest expected loss. Three other orders are one click away.
- The probability of fraud has the colors of a traffic light. Next to it stands what became of the 100 payments closest to it.
- Reasons are bars in percentage points. Red ones raise the probability, green ones lower it, and all of them add up to it. They replace a chart on a scale of log-odds.
- A decision is stored for the payment on the screen. When new alerts moved the rows of the queue, a click could reach the payment that had taken its place.
- Its page Simulator moved to Model watch. Model health begins with the verdict of the monitoring.

The streams

- A message that breaks the contract no longer stops anything. A text with the character zero stopped the storage of alerts for good, because PostgreSQL cannot hold it. Broken payments go to `refused-payments` and broken reports to the new topic `refused-reports`, each with its reason.
- A payment with a new kind of shop or a new channel is scored. Before, it was refused, and nobody looked at it.
- When a Python process of the scoring service dies, the service starts again from its last commit. Before, its payments were lost if later ones ran before the second attempt.
- A wrong date in one payment no longer empties the memory of the rule against bots, nor does it remove old days from the Delta table.
- The log of the Delta table stays small. It grew by 20 GB a month.
- The recall of the rule against bots is 65% of all payments that test a card. The 93% of version 2.0 left out the ones that hide their device.

The simulated bank

- A bank can have up to 60,000 cards. Before, such a bank ended the container of the simulator.
- A slow answer from Kafka at the start made the simulator begin with the first day again. It waits for its clock now.
- Another web site that is open in the browser can no longer send requests to the simulator.

The project

- MageML 0.9.13 replaces 0.9.9.
- All images run on Python 3.12, because NannyML supports no newer one. The code also runs on 3.13 and 3.14.
- Dependabot proposes no version of pandas that Evidently cannot use.
- A second `make up` replaces only the containers whose code has changed. On a new installation of Docker 29 it replaced every container that the project builds, and the stream stood still meanwhile.
- An app that runs without a container listens on 127.0.0.1, like the ports of the containers. Before, other computers in the network could reach it.
- `make check` needs 0.5 GB in place of 0.7. If a computer runs out of memory, Linux ends the check and the monitoring before Kafka and the streams.
- All ten containers together need 3.2 GB of memory, so 4 GB for Docker are still enough.
- PostgreSQL may use 384 MB in place of 256. That is enough for a bank that runs for months.
- New pages: components, decisions, monitoring, the lab, from a score to a decision, CatBoost's tools, and a tutorial in which you decide two cases. Methods, numbers and ideas from elsewhere have a list of sources at the end of a page, and a comment where the code uses them.

## 2.0.2 (December 2026)

- MageML 0.9.9 replaces 0.9.8.1. A running system keeps its data: after the change every stored row still matches the simulation.
- A stop during the replay takes less than 1 second in place of 9, and after a crash of Kafka the scores are back in 12.5 seconds in place of 15.5.
- The benchmarks are measured again with the new version.

## 2.0.1 (December 2026)

- The dashboard no longer shows an error while the first payments of a day are being stored, or for a case whose payments are not in the Delta table.
- An unexpected error shows visitors a short message. The details are in the log of the container.
- Two tutorials show the streaming pipelines in the MageML editor, and the way of a payment through Kafka, PostgreSQL and the Delta table.
- Dependabot skips the images of the project and leaves major versions of pyarrow to Streamlit.

## 2.0.0 (December 2026)

A new system with the purpose of the old one. Version 1 is in the git history, up to the commit `6873bd6`.

The payments

- A simulated bank with named columns replaces the synthesizer trained on `V1` to `V28`, whose fraud the model could not tell from genuine payments. Cards have a past now.
- Hours, amounts, bursts and attacks are calibrated on the real payments.
- Cardholders report fraud hours or days later, as they do at a bank.
- Incidents start on request, one of them with a kind of fraud that the model never saw.

The streams

- MageML replaces Mage. Five streams and a schedule run as one exported service.
- Every result is stored once, also after a crash. `make check` compares each row with the simulation.
- A profile per card gives 17 features. A second stream finds bots by their device.
- A Delta table replaces the loose Parquet files. Alerts, reports and decisions go to PostgreSQL.
- Broken messages go to a topic of their own with the reason.

The model

- A scorecard replaces the boosted trees. Its points explain each score exactly.
- Alerts follow the expected loss, and analysts set the cost of a review while the stream runs.
- The training repairs the labels with a review of the cases that look wrong.

The dashboard

- Six pages: overview, review queue, how the model decides, model health, simulator and streams.

The project

- Python 3.14 (3.12 and 3.13 work too), one linter configuration, locked environments with uv.
- Tests for all four projects, a benchmark, and a workflow that starts the whole system.
- The images take 1.5 GB in place of 4.0 GB, for amd64 and arm64.

## 1.0.0 (November 2025)

The first version: an SDV synthesizer, Kafka, a Mage pipeline with a CatBoost model, Parquet files and a Streamlit table.
