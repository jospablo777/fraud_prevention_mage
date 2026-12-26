# Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/system-dark.svg">
  <img alt="A simulated bank sends payments and reports to Kafka. One MageML service with five streams scores them and writes to Delta Lake and PostgreSQL. Analysts work in a dashboard that reads both stores and sets the limit for alerts." src="images/diagrams/system-light.svg">
</picture>

Payments go through Kafka into a MageML service that compares, scores and stores them. Analysts read the results in a dashboard. Three containers run the code of this project. The other three run Kafka, PostgreSQL and Kafka UI as published.

| Container | What it runs | Port |
| --- | --- | --- |
| `simulator` | the simulated bank, a FastAPI service | 8000 |
| `broker` | Apache Kafka in KRaft mode, one node | 9092 |
| `scoring` | the MageML service: a Rust engine with Python workers | 8090 |
| `postgres` | alerts, reports and decisions | none |
| `dashboard` | Streamlit, with DuckDB for the Delta table | 8501 |
| `kafka-ui` | a page to look into the topics | 8080 |

## The streams

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/streams-dark.svg">
  <img alt="The five streams with their topics, blocks and stores." src="images/diagrams/streams-light.svg">
</picture>

Each box in the picture is a file in [fraud_prevention_pipeline](../fraud_prevention_pipeline). MageML exports the pipelines as one service: its engine reads Kafka, calls the Python blocks and writes the results.

| Topic | Key | Written by | Read by |
| --- | --- | --- | --- |
| `payments` | card | simulator | `score_payments` |
| `fraud-reports` | card | simulator | `store_reports` |
| `scored-payments` | card | `score_payments` | `archive_scores` |
| `device-payments` | device | `score_payments` | `detect_card_testing` |
| `fraud-alerts` | card | `score_payments`, `detect_card_testing` | `store_alerts` |
| `refused-payments` | none | `score_payments` | people, in Kafka UI |

The key decides who sees what. Kafka gives all messages with one key to one consumer, in order. Keyed by card, a payment meets the profile of its card. Keyed by device, the payments of a bot meet each other. So the online payments go through Kafka a second time, with the device as their key.

Every message follows a JSON Schema in [contracts](../contracts). The simulator's tests and the pipeline's tests check their messages against the same files.

## Exactly once

A payment that is counted twice changes the profile of its card, and a lost alert leaves a fraud without a review. So the results of a batch and its position in Kafka commit together, and a crash leaves both or neither.

| Stream | What commits together |
| --- | --- |
| simulator | the messages of a batch and the simulated clock, in a Kafka transaction |
| `score_payments` | scores, alerts, refusals, the changed profiles and the position, in a Kafka transaction |
| `detect_card_testing` | the same for alerts and devices |
| `archive_scores` | the new files of the Delta table and the position, in one commit of the table's log |

MageML does this with one line per source, `delivery: exactly_once`. The simulator uses the transactions of `aiokafka` for the same purpose.

`store_alerts` and `store_reports` move their position after PostgreSQL has the rows. A crash in between sends the rows again, and the table skips a key that it already has. An earlier version kept the position in PostgreSQL, in the transaction of the rows. A test then stopped the database for 25 seconds. The streams started again while it was away, got no partition and stayed idle after its return, with the status "running". Now they try again until PostgreSQL answers.

`make check` tests the promise from end to end. The payments depend on a seed, so the tool computes them again, runs the blocks without Kafka, and compares each row in the lake and in PostgreSQL with what must be there.

## Memory of the past

`score_payments` remembers every card and `detect_card_testing` every device. This memory is MageML's keyed state: a block reads and assigns values in a dictionary, and the engine saves the changes with each transaction. A timer removes a device a day after its last payment.

The profile of a card is stored as a line of JSON text. A dictionary would be the natural choice, but the engine holds each value twice as a parsed tree, and a profile of 1 kB takes 7 kB in that form. With text, 20,000 cards need 300 MB less, and the stream reaches 23,450 payments a second in place of 15,230.

## Order

Kafka keeps the order within a partition. `payments` has three of them, and after a pause the stream reads one partition further than the others. A card stays in one partition, so its profile is always right. A bot's cards are spread over all three, so its payments reach `detect_card_testing` out of order.

The rule accepts any order. It looks for an hour with four cards wherever that hour falls, and it remembers payments for a day longer than it needs. The simulator does the rest: it stays within 12 simulated hours of the slowest partition. It stores the end of each partition with its clock and compares that with the offsets that the stream has committed.

An earlier version limited the unread payments to 100,000 and did not look at the hours. With one Kafka setting the partitions then ran 26 hours apart, and `make check` found that 4 of 10,195 alerts were missing. No unit test had noticed.

Real payments do not wait for a stream. With them, this rule could miss alerts after the service has been down for more than a day.

## Bad messages

`card_features` checks each payment before it touches the profile. A message that breaks the contract goes to `refused-payments` with the reason, the partition and the offset, and the stream goes on. An error in the code stops the stream instead. The service then reports itself as unhealthy, and no payment is skipped.

## Two stores

The Delta table holds every payment with its features and its score, partitioned by day. It is written in batches and read in large pieces: charts, drift, the history of a card. PostgreSQL holds the alerts, the reports and the decisions of the analysts, few rows that change one at a time.

`archive_scores` commits every five seconds, which adds up to 17,000 small files a day. The pipeline `maintain_lake` runs every ten minutes. It drops the days beyond the retention, merges the files of each day into one and deletes the old ones after an hour.

## Limits on disk and memory

A stack that somebody forgets on a laptop must not fill it. Each topic has a size limit (less than 3 GB for all of them), the lake keeps 30 days, the logs of a container stop at 30 MB, and every container has a memory limit.

## When something breaks

`make bench` kills the containers one after the other while payments arrive. The [benchmarks](../benchmarks/README.md#what-a-crash-costs) show how it measures.

| What stops | Effect | What happens then |
| --- | --- | --- |
| Scoring service | 0.7 s without scores | Kafka drops the open transaction. The new process loads the profiles of the last commit and reads the batch again |
| Simulator | 2.2 s without payments | It reads its clock from Kafka and goes on from there |
| PostgreSQL, for 20 s | alerts wait 22 s, scores do not | The alerts stay in Kafka until the table takes them. The dashboard says that the database does not answer |
| Kafka | 16 s without scores | The broker starts in 12 s, and its clients need some more to find it. Simulated time stands still until then |

Afterwards `make check` finds every payment, alert and report once.

## One implementation

The stream, the training, the dashboard and the check import the same three modules: [features.py](../fraud_prevention_pipeline/features.py), [scorecard.py](../fraud_prevention_pipeline/scorecard.py) and [explanations.py](../fraud_prevention_pipeline/explanations.py). With a copy in each place, the copies could drift apart, and the model would score numbers that it was not trained on.

## Decisions

| Decision | Alternative | Reason |
| --- | --- | --- |
| One service with six pipelines | a container per pipeline | They share one image and one engine. The streams still restart alone |
| A scorecard in a JSON file | a model registry and a model server | One small file, versioned in Git with the code that reads it |
| Profiles in the stream's state | a feature store or Redis | The profile commits with the position in Kafka, so both always agree |
| Delta Lake with DuckDB | a data warehouse | Both run inside the containers, and the files stay readable for other tools |
| A rule for bots | a graph model | Four cards on one device is a pattern that an analyst can check by eye |
| Kafka in the middle | one large pipeline | Each stream can stop, restart and catch up without the others |
