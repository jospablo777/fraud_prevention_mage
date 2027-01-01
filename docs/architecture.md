# Architecture

This page shows the system as a whole: its parts, the two paths through it, and the rules that hold it together. [Components](components.md) opens each part, and [Decisions](decisions.md) has the reasons with the alternatives.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/system-dark.svg">
  <img alt="A simulated bank sends payments and reports to Kafka. The scoring service scores them and writes to a Delta table and PostgreSQL. The monitoring service reads both and writes its verdicts to PostgreSQL. Analysts work in the dashboard. Whoever looks after the scorecard uses Model watch, which can also change the simulated bank." src="images/diagrams/system-light.svg">
</picture>

The system does three jobs at three speeds. The scoring service gives every payment a score within milliseconds. The monitoring service compares every hour and every day with the days on which the scorecard was tested. The training makes a new scorecard when somebody asks for one.

| Container | What it runs | Port |
| --- | --- | ---: |
| `simulator` | the simulated bank, a FastAPI service | 8000 |
| `broker` | Apache Kafka in KRaft mode, one node | 9092 |
| `scoring` | a MageML service: a Rust engine with Python blocks | 8090 |
| `monitoring` | a second MageML service, with the libraries for drift | 8091 |
| `postgres` | alerts, reports, decisions of the analysts, verdicts of the monitoring | none |
| `watch` | Model watch, the pages of the monitoring and of the lab | 8502 |
| `dashboard` | the pages of the analysts, in Streamlit | 8501 |
| `kafka-ui` | a page to look into the topics | 8080 |

Five of them run the code of this project. Kafka, PostgreSQL and Kafka UI run as published.

Three kinds of people use it:

| Who | Works with | Decides |
| --- | --- | --- |
| An analyst | the dashboard | whether a payment was fraud, case by case |
| Whoever looks after the scorecard | Model watch | whether to repair a source, write a rule, train again or do nothing |
| Whoever wants to learn | the lab in Model watch | what goes wrong at the bank |

## From a payment to a decision

1. The simulator sends a payment to the topic `payments`. Its key is the card.
2. The stream `score_payments` compares it with the past of the card, adds up the points and compares the expected loss with the cost of a review. The score is in the topic `scored-payments` 45 ms after the payment, in the median.
3. A suspicious payment also becomes an alert. It is in PostgreSQL after 0.2 seconds.
4. All online payments go through Kafka once more, with their device as the key. The stream `detect_card_testing` finds bots that try one card after the other on the same device.
5. Every five seconds `archive_scores` adds the scored payments to the Delta table.
6. An analyst opens the case in the dashboard, reads the reasons and decides. Hours or weeks later the cardholder may report the payment, and the report arrives through a topic of its own.

The [benchmarks](../benchmarks/README.md) say how the times were measured.

## From a change to a verdict

1. A payment page stops sending the device. The payments go on, and nothing breaks.
2. The scorecard takes a missing device for a sign of fraud. The alerts multiply.
3. The pipeline `watch_hours` compares each finished hour with the same hour of the test days. After three hours it writes a message.
4. When the day is over, `judge_days` measures its data, inputs, scores and reports, and names the main cause: 465 shops stopped sending the device.
5. Model watch shows the verdict within seconds. `tell_people` sends it to a chat, if there is an address for one.
6. A person has the page repaired. If the fraud itself had changed, the answer would be `make train`, and the new scorecard would come with the next image.

The path is slow on purpose. A day has to be over before it can be compared, and fraud has to be reported before anybody can count it. [Monitoring](monitoring.md) explains each measurement.

## The streams

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/streams-dark.svg">
  <img alt="The five streams with their topics, blocks and stores." src="images/diagrams/streams-light.svg">
</picture>

Each box in the picture is a file in [fraud_prevention_pipeline](../fraud_prevention_pipeline). MageML exports the pipelines as a service: its engine reads Kafka, calls the Python blocks and writes the results.

| Topic | Key | Written by | Read by |
| --- | --- | --- | --- |
| `payments` | card | simulator | `score_payments` |
| `fraud-reports` | card | simulator | `store_reports` |
| `scored-payments` | card | `score_payments` | `archive_scores` |
| `device-payments` | device | `score_payments` | `detect_card_testing` |
| `fraud-alerts` | card | `score_payments`, `detect_card_testing` | `store_alerts` |
| `refused-payments` | none | `score_payments` | people, in Kafka UI |

The key decides who sees what. Kafka gives all messages with one key to one consumer, in order. Keyed by card, a payment meets the profile of its card. Keyed by device, the payments of a bot meet each other.

## Exactly once

A payment that is counted twice changes the profile of its card, and a lost alert leaves a fraud without a review. So the results of a batch and its position in Kafka commit together, and a crash leaves both or neither. Kafka can do this because "the consumer's position is stored as a message in an internal topic" [[1](#references)]. The log of a Delta table has a place for such a position too, "to avoid duplicating data in the face of failures" [[2](#references)].

| Stream | What commits together |
| --- | --- |
| simulator | the messages of a batch and the simulated clock, in a Kafka transaction |
| `score_payments` | scores, alerts, refusals, the changed profiles and the position, in a Kafka transaction |
| `detect_card_testing` | the same for alerts and devices |
| `archive_scores` | the new files of the Delta table and the position, in one commit of the table's log |

MageML does this with one line per source, `delivery: exactly_once`. The simulator uses the transactions of `aiokafka` for the same purpose.

`store_alerts` and `store_reports` move their position after PostgreSQL has the rows. A crash in between sends the rows again, and the table skips a key that it already has. While PostgreSQL is away, both streams try again until it answers.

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

## What is stored where

| Store | Holds | Written by | Read by | Kept |
| --- | --- | --- | --- | --- |
| Kafka | messages on their way | simulator, streams | streams | a day |
| Delta table | every payment with features and score | `archive_scores` | dashboard, monitoring, check | 30 days |
| PostgreSQL, `public` | alerts, reports, decisions | two streams, dashboard | dashboard, monitoring, lab | for good |
| PostgreSQL, `monitoring` | verdicts and measurements | monitoring | Model watch, dashboard | for good |
| Volume of `scoring` | profiles of the cards, positions in Kafka | the engine | the engine | as long as the topics |
| Volume of `monitoring` | payments of the test days, fitted monitors | `set_reference` | monitoring | until the next scorecard |

The Delta table is written in batches and read in large pieces: charts, distributions, the history of a card. PostgreSQL has few rows that change one at a time.

`archive_scores` commits every five seconds, which adds up to 17,000 small files a day. The pipeline `maintain_lake` runs every ten minutes. It drops the days beyond the retention, merges the files of each day into one and deletes the old ones after an hour.

## The monitoring stands next to the stream

A monitor must not slow down or stop what it watches. Four rules follow from that:

- It has its own container, image and memory limit. If its libraries need 1.2 GB for a moment, the scores do not notice.
- It reads what the stream has stored: the Delta table, mounted read-only, and the reports in PostgreSQL. No block of the stream calls it or waits for it.
- It writes to its own schema only.
- It explains a score with the function that made it, because both images contain the same [scorecard.py](../fraud_prevention_pipeline/scorecard.py).

It also never asks the simulator, although the simulator knows every thief. The lab shows that truth on a page of its own, next to the verdicts.

## Two clocks

Simulated time runs 60 times as fast as the clock on the wall, and faster still when somebody skips a week. Every message carries the time of the bank in `event_time`. Akidau and others call these two event time and processing time [[3](#references)].

| Uses the time of the bank | Uses the clock on the wall |
| --- | --- |
| features, such as payments in an hour | waiting times and repeated attempts |
| the day of a payment in the Delta table | the schedules of the pipelines |
| the days and hours of the monitoring | how long Kafka keeps a message |
| the memory of a device, which ends after a day | the measured latency |

So the monitoring asks the data whether a day is over. It is, as soon as the table has payments from an hour after its end and a report has arrived since. After six hours without any report it stops waiting, because missing reports are one of the things it has to find.

A day of the bank goes from 04:00 to 04:00 UTC, when the fewest people pay.

## Contracts

The parts meet at eight interfaces. Each has a description that a program can check:

| Between | Described in | Checked by |
| --- | --- | --- |
| Simulator, streams | JSON Schemas in [contracts](../contracts) | the tests of both sides, against the same files |
| Training, stream, monitoring, dashboard | [scorecard.json](../fraud_prevention_pipeline/models/scorecard.json) | samples with known scores, replayed through the blocks |
| Streams, PostgreSQL | [schema.sql](../infra/postgres/schema.sql) | tests that write to a real database |
| Stream, Delta table and its readers | [scored-payment.schema.json](../contracts/scored-payment.schema.json) | the tests of the block, and `make check` |
| Monitoring, Model watch | `TABLES` in [monitoring.py](../fraud_prevention_pipeline/monitoring.py) | Model watch creates these tables in its tests |
| Simulator, Model watch | the HTTP API, with its own OpenAPI page | tests that start the real API |
| A scenario file, simulator | [scenario.schema.json](../contracts/scenario.schema.json) | a test that compares it with the code |
| Dashboard, scoring service | the API of a MageML service | a stand-in in the dashboard's tests, the real service in `make check` |

## Limits on disk and memory

A stack that somebody forgets on a laptop must not fill it. Each topic has a size limit, and all of them together stay below 3 GB. The Delta table keeps 30 days. The logs of a container stop at 30 MB. The monitoring service forgets its runs after two days and keeps no outputs of their blocks.

Every container has a memory limit. DuckDB may use 400 MB inside the monitoring, and a run judges at most 14 days, so a long pause does not need more memory than a short one.

If the computer itself runs out of memory, Linux ends one of the processes. [compose.yaml](../compose.yaml) tells it which ones to take first [[4](#references)]: the check, then the monitoring, the two web apps and Kafka UI. They repeat their work after a restart. Kafka, the streams, PostgreSQL and the simulator come last. In a test that took all memory of a machine with 4 GB, Linux ended Kafka UI, the monitoring and both web apps before it touched Kafka. Everything ran again within a minute, and `make check` found every row.

## Who may do what

All ports listen on 127.0.0.1, so nobody else in the network reaches them. Inside, each part gets what it needs:

- The two MageML services ask for a token. One token reads, another one also changes.
- Model watch reads PostgreSQL over a connection that cannot write. It passes only listed requests on to the simulator, and refuses changes that another web site sends.
- Kafka UI is set to read only.
- The dashboard and the monitoring have the Delta table mounted read-only.

The tokens and the password come from `.env`. The defaults are safe on one computer and nowhere else. [Operations](operations.md#what-a-real-deployment-would-need) lists what a bank would add.

## When something breaks

`make bench` kills the containers one after the other while payments arrive. The [benchmarks](../benchmarks/README.md#what-a-crash-costs) show how it measures.

| What stops | Effect | What happens then |
| --- | --- | --- |
| Scoring service | 1.4 s without scores | Kafka drops the open transaction. The new process loads the profiles of the last commit and reads the batch again |
| Simulator | 2.6 s without payments | It reads its clock from Kafka and goes on from there |
| PostgreSQL, for 20 s | alerts wait 22 to 28 s, scores do not | The alerts stay in Kafka until the table takes them. Both web apps say that the database does not answer |
| Kafka | 13 s without scores | The broker starts in 12 s, and the streams find it within a second. Simulated time stands still until then |
| Monitoring service | no verdicts, and nothing else | The pages say that it is silent. After the restart the next run, at most a minute later, judges up to 14 waiting days. The verdicts are the same as without the pause |
| Model watch or the dashboard | no pages | They keep nothing, so a restart is all they need |

Afterwards `make check` finds every payment, alert and report once.

## One implementation

The stream, the training, the monitoring, the dashboard and the check import the same modules: [features.py](../fraud_prevention_pipeline/features.py), [scorecard.py](../fraud_prevention_pipeline/scorecard.py) and [explanations.py](../fraud_prevention_pipeline/explanations.py). With a copy in each place, the copies could drift apart, and the model would score numbers that it was not trained on. A fourth module, [risk.py](../fraud_prevention_pipeline/risk.py), defines what people see of a score: its level, and the percentage points of each reason.

## References

1. Apache Kafka, ["Design"](https://kafka.apache.org/42/design/design/), section "Message Delivery Semantics".
2. Delta Lake, ["Delta Transaction Log Protocol"](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#transaction-identifiers), section "Transaction Identifiers".
3. T. Akidau and others, ["The Dataflow Model"](https://doi.org/10.14778/2824032.2824076), Proceedings of the VLDB Endowment 8(12), 2015.
4. Linux manual, [proc_pid_oom_score_adj(5)](https://man7.org/linux/man-pages/man5/proc_pid_oom_score_adj.5.html).
