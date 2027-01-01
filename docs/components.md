# Components

[Architecture](architecture.md) shows how the parts of the system work together. This page opens each part: what it does, what is inside, what it reads, writes and remembers, and what happens when it stops. [Decisions](decisions.md) has the reasons.

The C4 model of Simon Brown describes software on four levels: system context, containers, components and code [[1](#references)]. Architecture has the first two. This page has the third, and its links lead to the fourth.

| Component | Built with | Image | Memory, at most | Keeps |
| --- | --- | ---: | ---: | --- |
| [The simulated bank](#the-simulated-bank) | Python, NumPy, FastAPI | 269 MB | 300 MB | its clock and its changes, in Kafka |
| [Kafka](#kafka) | Apache Kafka 4.4 | as published | 580 MB | the messages of a day |
| [The scoring service](#the-scoring-service) | MageML: a Rust engine and Python blocks | 498 MB | 910 MB | the profile of every card |
| [The monitoring service](#the-monitoring-service) | MageML, NannyML, Evidently, River | 1.63 GB | 1.09 GB | a sample of the test days and the fitted monitors |
| [The case analysis](#the-case-analysis) | MageML, scikit-learn, CatBoost | 1.21 GB | 760 MB | its runs of two days |
| [PostgreSQL](#postgresql) | PostgreSQL 19 | as published | 180 MB | alerts, reports, decisions, verdicts |
| [The table of scored payments](#the-table-of-scored-payments) | Delta Lake | files | | 30 days of payments |
| [The Case desk](#the-case-desk) | FastAPI, Preact, DuckDB | 418 MB | 300 MB | nothing |
| [The dashboard](#the-dashboard) | Streamlit, DuckDB | 772 MB | 420 MB | nothing |
| [Model watch](#model-watch) | FastAPI, Preact | 198 MB | 90 MB | nothing |
| [The training](#the-training) | Polars, InterpretML, CatBoost | none | | files in Git |
| [The check](#the-check) | the code of the others | that of the dashboard | | nothing |

The size of an image is the sum of its layers. `docker images` shows about 30% more if Docker keeps the compressed layers too. The memory is the largest amount in several runs, measured 14 times a second: first starts with up to 42 days of history, every page of the three apps opened, several visitors on the page of the bank, and a skip of two weeks. The peaks do not come together. All containers needed 3.2 GB at the same moment at most, and 2.8 GB once they had caught up.

## The simulated bank

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/bank-service-dark.svg">
  <img alt="The simulator is one process. The runner moves the clock, the simulation makes a day from purchases, attacks, faults and reports, the outbox sorts its messages by time, and the publisher sends them to Kafka together with the clock." src="images/diagrams/bank-service-light.svg">
</picture>

The container `simulator` runs [data_synthesizer](../data_synthesizer). It has one half that computes what happens, and one that sends it at the right moment.

To compute a day, [simulation.py](../data_synthesizer/src/data_synthesizer/simulation.py) asks four modules. `purchases.py` makes what cardholders buy and `attacks.py` what thieves do. `faults.py` breaks messages, and `reports.py` decides who calls the bank and when. Each of them reads from `changes.py` how far every change has come on this day, as a number from 0 to 1. The random numbers come from `chance.py`, which has a generator for each purpose and each day of a seed. So day 60 can be computed without day 59, in about 20 ms.

Sending is a loop. Ten times a second [runner.py](../data_synthesizer/src/data_synthesizer/runner.py) asks [outbox.py](../data_synthesizer/src/data_synthesizer/outbox.py) for the messages up to the simulated time and hands them to [publisher.py](../data_synthesizer/src/data_synthesizer/publisher.py). A thread computes the next day in the meantime. Both days wait as numbers, 88 bytes for each payment, and a message is written when it goes out. Ready messages took 380 bytes each, and with 60,000 cards they ended the container.

| State | When | What goes out |
| --- | --- | --- |
| Whole days at once | at the first start, and after "Skip to a week" | up to 5,000 messages per batch, one batch after the other |
| Live | otherwise | what happened since the last tenth of a second |
| Waits for the scoring | the stream is 12 simulated hours behind | nothing |
| Paused | somebody pressed the button | nothing |
| No answer from Kafka | the broker is down | nothing. It tries again after 1 to 30 seconds |

The state of the simulator is in Kafka. The topic `simulator-clock` holds one record with the simulated time, the settings of the bank, its incidents and changes, and the end of each partition of `payments`. It commits in the same transaction as the messages. A new process reads it and goes on with the next millisecond. If its own settings describe another bank, it stops and says so.

Everything can be asked and changed over HTTP. http://127.0.0.1:8000/docs documents the requests.

| Requests | For |
| --- | --- |
| `/status`, `/start`, `/stop`, `/speed`, `/skip` | the clock |
| `/changes`, `/incidents`, `/calm` | what happens at the bank |
| `/scenarios`, `/scenario` | [files](monitoring-lab.md#change-the-bank-with-a-file) that describe a bank and its changes |
| `/world`, `/preview`, `/days/{day}`, `/cardholders/{card}` | the bank, a day and a person. They compute and change nothing |
| `/health`, `/metrics` | Docker and Prometheus |

A preview, a day and a person each need the memory for whole days of payments. They share one thread, so visitors wait for each other. With twelve of them at once the last picture came after 1.2 seconds, and the container used a quarter of its 768 MB. Before, each request had a thread of its own, and twelve at once ended the container. A bank may have up to 150,000 payments a day, three times as many as the standard one. Previews of such banks took 300 MB.

[The simulated bank](simulation.md) explains the people, and [the lab](monitoring-lab.md) the changes.

## Kafka

One node in KRaft mode, which needs no ZooKeeper. The container `topics` runs [create-topics.sh](../infra/kafka/create-topics.sh) once and ends.

| Topic | Key | Limit per partition | Read by |
| --- | --- | ---: | --- |
| `payments` | card | 256 MB | `score_payments` |
| `scored-payments` | card | 256 MB | `archive_scores` |
| `device-payments` | device | 96 MB | `detect_card_testing` |
| `fraud-alerts` | card | 32 MB | `store_alerts` |
| `fraud-reports` | card | 32 MB | `store_reports` |
| `refused-payments` | that of the message | 32 MB | people, in Kafka UI |
| `refused-reports` | that of the message | 32 MB | people, in Kafka UI |
| `simulator-clock` | `clock` | keeps the newest record | the simulator, after a start |

The first seven have three partitions and keep a day of messages, or less if the limit comes first. Together they can fill 2.2 GB. Kafka UI shows them at http://127.0.0.1:8080 and cannot write.

If the broker stops, simulated time stands still and all streams wait. Its volume holds the messages of the last day, and the alerts, reports and scored payments of that day could be written again from them. The decisions of the analysts are in PostgreSQL alone, and older payments in the volume `lake`, so these two need a backup.

## The scoring service

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/streams-dark.svg">
  <img alt="The five streams with their topics, blocks and stores." src="images/diagrams/streams-light.svg">
</picture>

The container `scoring` holds a service that MageML exported from [fraud_prevention_pipeline](../fraud_prevention_pipeline). Its engine is a program in Rust. It reads Kafka, gives each batch to the Python blocks, keeps their state and commits what they return. No MageML server runs next to it.

| Stream | Blocks | Keeps | Writes |
| --- | --- | --- | --- |
| `score_payments` | `card_features`, `score_payments`, `model_alerts`, `payments_by_device`, `refused_payments` | a profile of 1 kB per card | four topics |
| `detect_card_testing` | `card_testing` | the payments of each device for a day | alerts |
| `archive_scores` | none | nothing | the Delta table |
| `store_alerts` | none | nothing | PostgreSQL |
| `store_reports` | `check_reports` | nothing | PostgreSQL |
| `maintain_lake`, every ten minutes | `maintain_lake` | nothing | the Delta table |

A batch of `score_payments` has up to 2,000 payments, and the engine waits at most 20 ms for it to fill. This happens to it:

1. [card_features.py](../fraud_prevention_pipeline/transformers/card_features.py) checks each message and compares the payment with the profile of its card. The result is 17 features and a new profile. [refused_payments.py](../fraud_prevention_pipeline/transformers/refused_payments.py) describes each message that breaks its contract.
2. [score_payments.py](../fraud_prevention_pipeline/transformers/score_payments.py) looks up the points of all features at once with NumPy, and turns their sum into a probability. An alert follows if the expected loss is higher than the cost of a review.
3. [model_alerts.py](../fraud_prevention_pipeline/transformers/model_alerts.py) writes the three strongest reasons of each alert as sentences, and adds the points of all features as evidence.
4. [payments_by_device.py](../fraud_prevention_pipeline/transformers/payments_by_device.py) sends the online payments on with their device as the key.
5. The engine commits the messages, the changed profiles and the position in one Kafka transaction.

The cost of a review is a broadcast value. The dashboard changes it through the API of the service, and the next batch uses it.

When the service stops, Kafka drops the open transaction. The new process loads the profiles of the last commit and reads the batch again. If a stream stops, because a block raised an error or Linux ended its Python process, the service ends before the commit and Docker starts it again. [When a worker dies](architecture.md#when-a-worker-dies) has the reasons.

Port 8090 has the API of a MageML service, with a token: `/v1/streams` for state and lag, `/v1/streams/{name}/broadcast` for the values, `/v1/pipelines/{name}/runs` for scheduled pipelines, `/metrics` for Prometheus.

[Architecture](architecture.md#exactly-once) explains the transactions, the memory and the order of messages. [How fraud is found](detection.md) has the features and the scorecard.

## The monitoring service

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/monitoring-dark.svg">
  <img alt="The four pipelines of the monitoring service, block by block." src="images/diagrams/monitoring-light.svg">
</picture>

The container `monitoring` holds a second service from the same project, with the libraries that compare distributions. It reads what the scoring has stored, and the scoring never waits for it.

| Pipeline | Starts | Works if | Takes |
| --- | --- | --- | ---: |
| `set_reference` | every minute | the scorecard has no reference yet, and its test days are over | 7.4 s |
| `judge_days` | every minute | a day is over and has no verdict, or late rows changed one | 3.6 s |
| `watch_hours` | every minute | an hour is over | 2.7 s |
| `report_day` | when somebody asks for the report of a day | | 2 s |

A conditional block at the beginning ends a run that has nothing to do, after a fraction of a second. MageML skips a start while the last run still works.

Six blocks of `judge_days` measure independently of each other: `check_data`, `compare_inputs`, `explain_scores`, `estimate_performance`, `count_reports` and `explain_fraud`. All return rows of one form: monitor, subject, value, usual value, lower and upper limit, details. `diagnose` reads these rows, finds the main cause and writes the sentences. A new measurement needs a block that returns such rows and, if it should lead to a finding, a rule in `diagnose`.

`save_verdicts` then replaces a day with all its measurements in one transaction, and `tell_people` writes a notice for each cause that is new.

| Table of the schema `monitoring` | One row is |
| --- | --- |
| `reference` | a scorecard with its test days, limits and usual values |
| `days` | the verdict on a day: findings, and the state of each question |
| `measures` | a measurement of a day with its limits |
| `hours` | a signal in an hour |
| `shifts` | an hour at which a signal went to another level |
| `notices` | what people were told |
| `reports` | a report of Evidently as compressed HTML |

The volume `monitoring` keeps a sample of 20,000 payments of the test days, the usual values of each shop and of the reports, and the fitted monitors of NannyML. If it gets lost, `set_reference` makes all of it again from the lake, as long as the lake still has these days.

One Python process runs all pipelines, one after the other, and MageML replaces it after 60 blocks. The fitting takes up to 1 GB, and a new process needs 0.4 GB. DuckDB may use 400 MB and two threads.

When the monitoring stops, payments and alerts go on. The days without a verdict wait, and the next run judges up to 14 of them. [Model watch](#model-watch) shows that the monitor is late or silent.

[Monitoring](monitoring.md) explains the measurements and how well they work.

## The case analysis

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/case-analysis-dark.svg">
  <img alt="The four pipelines of the case analysis. explain_cases takes new alerts and asks five questions about each, here about a payment of €2,088 with a score of 56%: it is rarer than 99.8% of the payments, boosted trees say 69%, eight versions say 48 to 63%, the pattern is large payments in a new country, and 12 of 20 similar cases were fraud. learn_usual, find_patterns and describe_model learn from the days of the bank." src="images/diagrams/case-analysis-light.svg">
</picture>

The container `analysis` holds a third service from the same project. It prepares what the [Case desk](#the-case-desk) shows beside a score. No score and no alert depends on it.

| Pipeline | Starts | Works if | Takes |
| --- | --- | --- | ---: |
| `explain_cases` | every minute | an alert has no answers yet, or an open case has those of yesterday | 6.1 s |
| `learn_usual` | every minute | a day is over | 8.2 s |
| `find_patterns` | every minute | a day is over, and 50 payments were reported as fraud | 2.6 s |
| `describe_model` | every minute | the same, and the closed cases have their answers | 24.1 s |

The times are medians of six simulated banks ([cases.json](../benchmarks/results/cases.json)), the first one for the alerts of four weeks. As in the monitoring, a conditional block ends a run that has nothing to do.

Five blocks of `explain_cases` work independently of each other:

| Block | Asks | Answers with |
| --- | --- | --- |
| [label_unusual.py](../fraud_prevention_pipeline/transformers/label_unusual.py) | the isolation forest of the last 14 days | a rank among these payments, a label for the rarest 0.5%, and its reasons |
| [ask_second_opinion.py](../fraud_prevention_pipeline/transformers/ask_second_opinion.py) | 400 boosted trees | a probability, and the SHAP value of each detail |
| [ask_versions.py](../fraud_prevention_pipeline/transformers/ask_versions.py) | the eight models whose mean is the scorecard | eight probabilities |
| [find_similar.py](../fraud_prevention_pipeline/transformers/find_similar.py) | the closed alerts of other cards | how many of the 20 closest were fraud, five of them, and the closest one that ended differently |
| [match_pattern.py](../fraud_prevention_pipeline/transformers/match_pattern.py) | the six groups of reported fraud | the group that the payment resembles, or none |

The other three pipelines learn from whole days. Each takes a sample of 60,000 or 100,000 payments with all reported and all suspicious ones, and gives every row a weight, so the sums stand for the whole bank. An alert counts as closed a week after its payment, and as genuine if nobody reported it until then. The track record and the similar cases use only alerts of days that the scorecard had not seen in its training, because it is right about the others too often.

| Table of the schema `analysis` | One row is |
| --- | --- |
| `cases` | an alert with its five answers |
| `forests` | an isolation forest as a file of 0.7 MB. The newest three stay |
| `facts` | what a page shows about many payments: patterns, suggested rules, track record, importance and six more |

Both trained models come as files in the image, next to the scorecard: [second_opinion.cbm](../fraud_prevention_pipeline/models/second_opinion.cbm) and [versions.npz](../fraud_prevention_pipeline/models/versions.npz). `make train` writes all three, so they come from the same payments.

One Python process runs all pipelines, and MageML replaces it after 60 blocks. When the service stops, new alerts wait without the five answers. The next run takes up to 4,000 of them, the newest first. At the first start, many alerts come before the first forest and the first patterns. They get these two answers as soon as both know their day. A forest knows its own 14 days and the two after them. If its tables get lost, the next runs make them again from the lake and the alerts.

[From a score to a decision](interpretation.md) explains the methods, the research behind them and how well they work.

## PostgreSQL

One database with four schemas. [schema.sql](../infra/postgres/schema.sql) creates `public` with the volume. The monitoring, the case analysis and the Case desk each create their own schema when they first need it, so an existing installation gets them without a migration.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/tables-dark.svg">
  <img alt="The tables by schema. The key payment_id joins alerts, fraud_reports and reviews in public, cases in analysis, steps and practice in desk, and the payments in the Delta table. The view review_queue reads the three tables of public. The key model_version joins reference, days, measures, hours and shifts in the schema monitoring. Forests, facts, rules, notices and reports stand alone." src="images/diagrams/tables-light.svg">
</picture>

| Table | Written by | Read by |
| --- | --- | --- |
| `alerts` | `store_alerts` | Case desk, dashboard, case analysis, lab |
| `fraud_reports` | `store_reports` | Case desk, dashboard, monitoring, case analysis, lab |
| `reviews` | the analysts, through the Case desk or the dashboard | Case desk, dashboard, case analysis |
| `review_queue`, a view | | dashboard, check |
| the seven tables of `monitoring` | the monitoring service | Model watch, Case desk, dashboard |
| the three tables of `analysis` | the case analysis | Case desk |
| the three tables of `desk` | the Case desk | Case desk |

`reviews` only grows. An analyst who changes a decision adds a row, and the view takes the latest one. A case leaves the queue with a decision, with a report, or a week after the payment.

While the database is away, `store_alerts` and `store_reports` try again until it answers. The messages stay in Kafka until then.

After five simulated months the largest tables had 66 MB (`analysis.cases`) and 50 MB (`alerts`). PostgreSQL cleans up to three tables at the same time and reads a sample of 30,000 rows from each. With the largest ones that came to 280 MB. Its limit is 384 MB, because it does not grow further with more rows.

## The table of scored payments

A folder in the volume `lake`, in the format of [Delta Lake](https://delta.io): Parquet files and a log that says which of them count. It holds each payment with its 17 features, its score, the limit that was in force and the times of its way through the system.

- `archive_scores` appends a batch every five seconds. The log entry of the batch contains the position in Kafka, so the same payment cannot get in twice.
- `maintain_lake` merges the small files of each day into one, drops days older than 30, and deletes files that nothing refers to after an hour.
- The files are partitioned by date. A query for one day opens only the files of that day.
- The monitoring, the case analysis, the Case desk, the dashboard and the check read it with DuckDB, inside their own process. A reader sees the last complete version of the table, also while the stream writes.

## The Case desk

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/desk-dark.svg">
  <img alt="In the browser, five pages and the web kit. They send questions and decisions to the server. The server reads the cases from PostgreSQL and writes decisions there, computes scores and what-ifs with the files of the model, and asks the Delta table for the history of a card and for the test of a rule." src="images/diagrams/desk-light.svg">
</picture>

The container `desk` runs [case_desk](../case_desk), the app in which an analyst reads a case and decides. It is built like Model watch: a small server, and pages that a browser loads as plain JavaScript modules.

| Address | Answers with | From |
| --- | --- | --- |
| `/api/queue`, `/api/decided` | the open cases in the chosen order, and the last decisions | PostgreSQL, the Delta table |
| `/api/cases/{payment}` | score, reasons, the five answers of the case analysis, similar cases, the smallest changes | PostgreSQL, the model |
| `/api/cases/{payment}/around`, `/api/search`, `/api/scores` | the history of the card, its device and the shop, and the scores of the week | the Delta table |
| `/api/whatif`, `/api/whatif/curves`, `…/changes`, `…/map` | the score of a changed payment | the model |
| `/api/steps`, `/api/feedback` | what analysts did with a case, and what they think of the reasons | PostgreSQL |
| `/api/facts/{name}`, `/api/model` | what the case analysis knows about many payments, and the tests of the scorecard | PostgreSQL, the model |
| `/api/rules`, `/api/rules/test` | the rules that analysts propose, and what a rule would have found | PostgreSQL, the Delta table |
| `/api/practice`, `/api/practice/case` | a closed case by chance, and the answers of an analyst | PostgreSQL |

The server holds the scorecard, its eight versions and the newest isolation forest in memory. An alert of the scorecard carries the 17 details of its payment, so its score and its reasons take no query to the lake. The Delta table has the details of the others, for 30 days. A question about a changed payment goes through [whatif.py](../fraud_prevention_pipeline/whatif.py), which also moves the details that depend on the changed one. On the demo with 1.4 million payments, a what-if took 5 ms, the curves of all 17 details 16 ms, the smallest changes 24 ms, a whole case 32 to 52 ms, and the test of a rule on all stored days 150 ms.

| Table of the schema `desk` | One row is |
| --- | --- |
| `steps` | something that an analyst did with a case: a check, a scenario, an answer about the reasons, "later", a decision |
| `rules` | a proposed rule with the result of its test |
| `practice` | an answer on the page Practice |

A decision is a step that also keeps the score, the points and the second opinion that the analyst saw. The same transaction adds a row to `reviews`, where the other parts of the system look for decisions. Nothing is changed or deleted later. "Change to genuine" adds one more row, and the last one counts.

The five pages are in [web/pages](../case_desk/src/case_desk/web/pages), and the parts of a case in [web/parts](../case_desk/src/case_desk/web/parts). The address of the page holds the case, so a link opens it for a colleague. The name of the analyst and the order of the list stay in the browser.

| If this is away | The app still has |
| --- | --- |
| the case analysis | the cases, the scores, their reasons, every what-if, decisions |
| the Delta table | all of that, without the history of the card and the test of rules |
| PostgreSQL | nothing. It says so, and tries again |

[Work a case](tutorials/work-a-case.md) goes through a case step by step.

## The dashboard

The container `dashboard` runs [risk_viewer](../risk_viewer), a Streamlit app that shows the bank live: payments, alerts, money and the state of the streams. It has what a bank has, and no connection to the simulator.

| Page | Reads | Writes |
| --- | --- | --- |
| Overview | the Delta table, `alerts`, `review_queue` | |
| Review queue | `review_queue`, the history of the card and the device from the Delta table | `reviews` |
| How it decides | the scorecard | |
| Model health | reports, the Delta table, the last verdict of the monitoring | the cost of a review, through the scoring service |
| Streams | the API of the scoring service | |

Its modules follow the sources: `lake.py` has the SQL for the Delta table, `cases.py` that for PostgreSQL, and `services.py` the requests to the scoring service. `charts.py` holds all charts. `panels.py` writes what Streamlit has no widget for, the traffic light with the probability and the bars of the reasons. Points and sentences come from the code of the stream, and [risk.py](../fraud_prevention_pipeline/risk.py) turns the points into percentage points.

A case shows the probability with its level, the outcome of the 100 payments closest to it, the expected loss, and what each feature added or took. [Decisions](decisions.md#what-an-analyst-sees) has the reasons and the research behind this view. A button opens the same case in the Case desk, which has more to say about it. Both apps sort the open cases in the same way and write their decisions to the same table.

## Model watch

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/watch-dark.svg">
  <img alt="In the browser, nine pages and the web kit. They ask the server every few seconds. The server reads PostgreSQL, asks the monitoring service for its last runs and passes requests on to the simulator." src="images/diagrams/watch-light.svg">
</picture>

The container `watch` runs [model_watch](../model_watch), for whoever looks after the scorecard and for the lab.

The server has seven addresses for data.

| Address | Answers with | From |
| --- | --- | --- |
| `/api/monitor` | verdicts, measurements and notices of the last 120 days, 18 kB compressed for a month | PostgreSQL |
| `/api/days/{day}` | the bars of the charts, broken shops and missed payments of one day | PostgreSQL |
| `/api/hours` | the signals of the last days | PostgreSQL |
| `/api/service` | the last run of each pipeline | the monitoring service |
| `/api/reports/{day}` | the report of Evidently. A `POST` has it made | PostgreSQL, the monitoring service |
| `/api/truth` | what became of every theft | the simulator, and the alerts |
| `/api/lab/…` | what the simulator says. Only listed requests pass | the simulator |

The pages share a loader for data ([live.js](../web_kit/kit/live.js)). It asks for each address every few seconds while the page is visible, sends the hash of what it has, and draws again only if something is new. The address of the page holds the chosen day, shop and feature. Nine modules in [web/pages](../model_watch/src/model_watch/web/pages) draw the pages, with charts and controls from the [web kit](../web_kit).

The app has two halves. The five pages of the monitor read the schema `monitoring`, and the four pages of the bank ask the simulator. Without `SIMULATOR_URL` the server has neither `/api/lab` nor `/api/truth`, and the pages do not appear.

If something is away, the page says what: the database, the simulator, or a pipeline that failed. The server itself keeps nothing, so a restart costs nothing.

## The training

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/training-dark.svg">
  <img alt="make train computes the features of 56 days, reviews the labels, trains three candidates, tests them on 14 days and exports a table of points. The scorecard goes to the stream, the two services, the web apps for analysts and the tests." src="images/diagrams/training-light.svg">
</picture>

`make train` runs [ml_and_experimentation](../ml_and_experimentation) on your computer, outside of the containers. It needs no Kafka, because it can compute the days that the stream will carry.

Its result is a file, [scorecard.json](../fraud_prevention_pipeline/models/scorecard.json): the points of every range of every feature, the policy for alerts, the days of the training and of the test, and the results there. A new scorecard is a change in Git, and the images contain it. The training also writes samples that the tests of the pipeline replay, so a stream that computes one feature differently fails its tests.

The [model card](model-card.md) has the results.

## The check

`make check` starts the container `bench` for a minute. It asks the simulator for the bank's settings, incidents and changes, computes every payment again, runs the blocks of the stream on them in one process, and compares each row with the Delta table and with PostgreSQL. [check.py](../benchmarks/src/fraud_bench/check.py) reports rows that are missing, repeated or different.

The same container has two more tests. `docker compose run --rm bench lesson 03-devices-go-missing silent_shops` plays a lesson of the lab and waits for the right verdict. `docker compose run --rm bench desk` waits until the case analysis has answered for every open case, opens 20 cases in the Case desk, and compares their scores, their reasons and the order of the list with the stores. CI runs all three on every pull request.

## What they share

| Shared code | Used by | Because |
| --- | --- | --- |
| [features.py](../fraud_prevention_pipeline/features.py) | stream, training, case analysis, Case desk, check | a feature has one definition |
| [scorecard.py](../fraud_prevention_pipeline/scorecard.py) | everything that reads a score | a score means the same everywhere |
| [explanations.py](../fraud_prevention_pipeline/explanations.py) | stream, monitoring, case analysis, Case desk, dashboard | a reason has one wording |
| [risk.py](../fraud_prevention_pipeline/risk.py) | Case desk, dashboard, case analysis, training | a level has the same edges everywhere, and a reason the same size |
| [stores.py](../fraud_prevention_pipeline/stores.py) | monitoring, case analysis | a day of the bank has the same hours in both |
| [usual.py](../fraud_prevention_pipeline/usual.py) | case analysis, Case desk | a changed payment is judged by the same forest |
| [rules.py](../fraud_prevention_pipeline/rules.py) | case analysis, Case desk | a rule finds the same payments in SQL and in NumPy |
| [whatif.py](../fraud_prevention_pipeline/whatif.py) | Case desk, [benchmarks](../benchmarks) | the study measures the answers that an analyst gets |
| [contracts](../contracts) | the tests of the simulator and of the pipeline | both sides agree on the messages |
| [scenario.py](../data_synthesizer/src/data_synthesizer/scenario.py) | simulator, its JSON Schema | the page and a file mean the same change |
| [web_kit](../web_kit) | Model watch, Case desk | both look and work the same |

The services share no process and no memory. They meet in Kafka, in PostgreSQL, in the Delta table, and in the HTTP interfaces above.

## References

1. S. Brown, [The C4 model for visualising software architecture](https://c4model.com).
