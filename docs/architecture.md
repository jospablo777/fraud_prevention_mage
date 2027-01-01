# Architecture

This page shows the system as a whole: its parts, the two paths through it, and the rules that hold it together. [Components](components.md) opens each part, and [Decisions](decisions.md) has the reasons with the alternatives.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/system-dark.svg">
  <img alt="A simulated bank sends payments and reports to Kafka. The scoring service scores them and writes to a Delta table and PostgreSQL. Two more services read both stores: the monitoring judges each day, and the case analysis adds five views to each alert. Analysts decide in the Case desk. The dashboard shows the bank live and sets the limit for alerts. Model watch shows the verdicts and can change the simulated bank." src="images/diagrams/system-light.svg">
</picture>

The system does four jobs at four speeds. The scoring service gives every payment a score within milliseconds. Within a minute, the case analysis asks other models and older cases about each alert. The monitoring service compares every hour and every day with the days on which the scorecard was tested. The training makes a new scorecard when somebody asks for one.

| Container | What it runs | Port |
| --- | --- | ---: |
| `simulator` | the simulated bank, a FastAPI service | 8000 |
| `broker` | Apache Kafka in KRaft mode, one node | 9092 |
| `scoring` | a MageML service: a Rust engine with Python blocks | 8090 |
| `monitoring` | a second MageML service, with the libraries for drift | 8091 |
| `analysis` | a third MageML service, with the models that give a second view of an alert | 8092 |
| `postgres` | alerts, reports, decisions of the analysts, results of the monitoring and the case analysis | none |
| `desk` | the Case desk, where analysts read a case and decide | 8503 |
| `dashboard` | the bank live and the queue of alerts, in Streamlit | 8501 |
| `watch` | Model watch, the pages of the monitoring and of the lab | 8502 |
| `kafka-ui` | a page to look into the topics | 8080 |

Seven of them run the code of this project. Kafka, PostgreSQL and Kafka UI run as published.

Four kinds of people use it:

| Who | Works with | Decides |
| --- | --- | --- |
| An analyst | the Case desk | whether a payment was fraud, case by case |
| Whoever leads the analysts | the dashboard | what a review may cost, and so how many alerts there are |
| Whoever looks after the scorecard | Model watch | whether to repair a source, write a rule, train again or do nothing |
| Whoever wants to learn | the lab in Model watch | what goes wrong at the bank |

## From a payment to a decision

1. The simulator sends a payment to the topic `payments`. Its key is the card.
2. The stream `score_payments` compares it with the past of the card, adds up the points and compares the expected loss with the cost of a review. The score is in the topic `scored-payments` 44 ms after the payment, in the median.
3. A suspicious payment also becomes an alert. It is in PostgreSQL after 0.2 seconds.
4. Every online payment that names its device goes through Kafka once more, with the device as the key. The stream `detect_card_testing` finds bots that try one card after the other on the same device.
5. Every five seconds `archive_scores` adds the scored payments to the Delta table.
6. Within a minute, the pipeline `explain_cases` adds five views of the alert: whether the payment is unusual, what a second model and eight versions of the scorecard say, how similar cases ended, and which kind of fraud it resembles.
7. An analyst opens the case in the Case desk, reads the reasons, asks what would change the score, and decides. Hours or weeks later the cardholder may report the payment, and the report arrives through a topic of its own.

After a day of the bank, the closed cases teach the next ones. The case analysis learns again what is usual, which kinds of fraud there are, and how often a score like this one was right.

The [benchmarks](../benchmarks/README.md) say how the times were measured.

## From a change to a verdict

1. A payment page stops sending the device. The payments go on, and nothing breaks.
2. The scorecard takes a missing device for a sign of fraud. The alerts multiply.
3. The pipeline `watch_hours` compares each finished hour with the same hour of the test days. Four hours after the fault it writes a message.
4. When the day is over, `judge_days` measures its data, inputs, scores and reports, and names the main cause: 465 shops stopped sending the device.
5. Model watch shows the verdict within seconds. `tell_people` sends it to a chat, if there is an address for one.
6. A person has the page repaired, and three hours later a second message says that the devices are back. If the fraud itself had changed, the answer would be `make train`, and the new scorecard would come with the next image.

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
| `refused-payments` | that of the message | `score_payments` | people, in Kafka UI |
| `refused-reports` | that of the message | `store_reports` | people, in Kafka UI |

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

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/commits-dark.svg">
  <img alt="A transaction of score_payments holds scores, alerts, refusals, new profiles and the position. After a crash before the commit, batch 2 is read again. After a crash behind it, the stream goes on with batch 3. If store_alerts ends after its rows and before its position, the batch comes again and the table skips each known key. Each row is there once in all three cases." src="images/diagrams/commits-light.svg">
</picture>

`make check` tests the promise from end to end. The payments depend on a seed, so the tool computes them again, runs the blocks without Kafka, and compares each row in the lake and in PostgreSQL with what must be there.

## Memory of the past

`score_payments` remembers every card and `detect_card_testing` every device. This memory is MageML's keyed state: a block reads and assigns values in a dictionary, and the engine saves the changes with each transaction. A timer removes a device a week after its last payment. The timers follow the clock of the engine. If they followed the time in the payments, a single one with a wrong date in the future would make the rule forget every device.

The profile of a card is stored as a line of JSON text, and so are the payments of a device. A dictionary would be the natural choice, but the engine holds each value twice as a parsed tree, and a profile of 1 kB takes 7 kB in that form. With text, 20,000 cards need 300 MB less, and the stream reaches 23,450 payments a second in place of 15,230.

## Order

Kafka keeps the order within a partition. `payments` has three of them, and after a pause the stream reads one partition further than the others. A card stays in one partition, so its profile is always right. A bot's cards are spread over all three, so its payments reach `detect_card_testing` out of order.

The rule accepts any order. It looks for an hour with four cards wherever that hour falls, and it remembers payments for a day longer than it needs. The simulator does the rest: it stays within 12 simulated hours of the slowest partition. It stores the end of each partition with its clock and compares that with the offsets that the stream has committed.

An earlier version limited the unread payments to 100,000 and did not look at the hours. With one Kafka setting the partitions then ran 26 hours apart, and `make check` found that 4 of 10,195 alerts were missing. No unit test had noticed.

The limit holds for the scoring. `archive_scores` writes the Delta table behind it, and after a pause of 30 days one partition arrived there 18 hours later than another. So the monitoring compares the number of payments of each day and each hour with the number it knows, and measures again what has more of them now.

Real payments do not wait for a stream. With them, this rule could miss alerts after the service has been down for more than a day.

## Bad messages

A message that some store refuses would stop its stream, and all messages behind it would wait. PostgreSQL, for example, cannot store a text with the character zero, "regardless of the specific character set" [[3](#references)]. So the two blocks that read the bank's topics, `card_features` and `check_reports`, first check each message against its [contract](../contracts). [contracts.py](../fraud_prevention_pipeline/contracts.py) holds the rules for both:

- A text has 1 to 200 characters, and every store can hold them.
- An amount lies between zero and a billion euros, and a place on Earth.
- A date is of this century. Programs without a date often send one of the year 1 or of 1970.
- A payment is at most a day later than its message. The simulated calendar runs ahead of the clock on the wall, so [compose.yaml](../compose.yaml) raises this limit.
- A payment has at most 100 levels of lists and objects. In a message with more than 127, the engine no longer finds the key that leads to the profile of the card.

Other fields, and categories that nobody knows, get through. Fowler recommends to "be as tolerant as possible when reading data from a service" [[4](#references)], and a new name is a matter for the monitoring.

A broken payment goes to the topic `refused-payments` with the reason, the start of its text, the partition and the offset. A broken report goes to `refused-reports` as it was, with the error in a header. Both streams go on.

[test_contracts.py](../fraud_prevention_pipeline/tests/test_contracts.py) says what holds for every message: it is either scored or refused, nothing raises an error, and a real PostgreSQL stores every alert. Hypothesis [[5](#references)] makes up messages that try to break this. In its first run it found payments that arrive after a newer one of the same card. Their shop had been known for a negative number of days.

## When a worker dies

MageML runs the Python blocks in processes of their own, and Linux ends such a process when the container has no memory left. By default the engine gives a failed batch to a new process a second later. Meanwhile the next batch of the same partition has run. For a stream with a memory that is too late: the profile of a card has then seen the later payments first.

So the two streams with a memory never try again. They stop, nothing after the last commit becomes visible, and the service ends. Docker starts it again, and all streams go on from their last commit. Two settings do this: `retries: 0` in the pipelines and `MAGE_SERVICE_EXIT_ON_STREAM_FAILURE` in [compose.yaml](../compose.yaml).

An error in the code of a block takes the same way. The service then starts again and again at the same payment until somebody repairs the block, and no payment is skipped. [Operations](operations.md#scoring-starts-again-and-again) says what to do.

## What is stored where

| Store | Holds | Written by | Read by | Kept |
| --- | --- | --- | --- | --- |
| Kafka | messages on their way | simulator, streams | streams | a day |
| Delta table | every payment with features and score | `archive_scores` | monitoring, case analysis, Case desk, dashboard, check | 30 days |
| PostgreSQL, `public` | alerts, reports, decisions | two streams, Case desk, dashboard | monitoring, case analysis, all web apps | for good |
| PostgreSQL, `monitoring` | verdicts and measurements | monitoring | Model watch, Case desk, dashboard | for good |
| PostgreSQL, `analysis` | the five views of each alert, and what is known about all | case analysis | Case desk | a row per alert, and the newest facts |
| PostgreSQL, `desk` | what analysts did with a case, rules they propose, answers of the practice | Case desk | Case desk | for good |
| Volume of `scoring` | profiles of the cards, positions in Kafka | the engine | the engine | as long as the topics |
| Volume of `monitoring` | 20,000 payments of the test days, the usual values of each shop and of the reports, fitted monitors | `set_reference` | monitoring | until the next scorecard |
| Volume of `analysis` | the history of its runs | the engine | the engine | two days |

The Delta table is written in batches and read in large pieces: charts, distributions, the history of a card. PostgreSQL has few rows that change one at a time. [Components](components.md#postgresql) has a picture of its tables.

`archive_scores` commits every five seconds, which adds up to 17,000 small files a day. The pipeline `maintain_lake` runs every ten minutes. It drops the days beyond the retention, merges the files of each day into one and deletes the old ones after an hour. The log of the table grows as well. Delta keeps its entries for 30 days, and each checkpoint names all deleted files, which would add 20 GB a month here. The same pipeline deletes the entries that no reader needs any more, in the order that the protocol of Delta describes.

## Two services stand next to the stream

A monitor must not slow down or stop what it watches, and neither must a model that only adds a view. Four rules follow for the monitoring and for the case analysis:

- Each has its own container, image and memory limit. If its libraries need 1 GB for a moment, the scores do not notice.
- Both read what the stream has stored: the Delta table, mounted read-only, and PostgreSQL. The monitoring takes the reports of the cardholders from there, the case analysis also the alerts and the decisions. No block of the stream calls them or waits for them.
- Each writes to its own schema only.
- Both explain a score with the function that made it, because every image that reads a score contains the same [scorecard.py](../fraud_prevention_pipeline/scorecard.py).

They also never ask the simulator, although the simulator knows every thief. The lab shows that truth on a page of its own, next to the verdicts.

Only the scorecard and the rule against bots raise an alert. Nothing that the case analysis finds changes that, so an analyst can trace every alert back to a table of points or to one rule. Without the case analysis, the Case desk lacks these five views, the list of unusual payments without an alert, and most of the pages Patterns, The model and Specialists. The score, its reasons and each what-if come from the files of the model in its own image.

## Two clocks

Simulated time runs 60 times as fast as the clock on the wall, and faster still when somebody skips a week. Every message carries the time of the bank in `event_time`. Akidau and others call these two event time and processing time [[6](#references)].

| Uses the time of the bank | Uses the clock on the wall |
| --- | --- |
| features, such as payments in an hour | waiting times and repeated attempts |
| the day of a payment in the Delta table | the schedules of the pipelines |
| the days and hours of the monitoring | how long Kafka keeps a message |
| the memory of a device, which ends after a day | the measured latency |

So the monitoring asks the data whether a day is over. It is, as soon as the table has payments from an hour after its end and a report has arrived since. After six hours without any report it stops waiting, because missing reports are one of the things it has to find.

A terminal with a wrong clock sends payments from the future. The time at the bank is therefore that of the newest hour with at least ten payments, and a single wrong date moves nothing.

A day of the bank goes from 04:00 to 04:00 UTC, when the fewest people pay.

## Contracts

The parts meet at nine interfaces. Each has a description that a program can check:

| Between | Described in | Checked by |
| --- | --- | --- |
| Simulator, streams | JSON Schemas in [contracts](../contracts) | the tests of both sides, against the same files |
| Training, and everything that reads a score | [scorecard.json](../fraud_prevention_pipeline/models/scorecard.json) | samples with known scores, replayed through the blocks |
| Streams, PostgreSQL | [schema.sql](../infra/postgres/schema.sql) | tests that write to a real database |
| Stream, Delta table and its readers | [scored-payment.schema.json](../contracts/scored-payment.schema.json) | the tests of the block, and `make check` |
| Monitoring, Model watch | `TABLES` in [monitoring.py](../fraud_prevention_pipeline/monitoring.py) | Model watch creates these tables in its tests |
| Case analysis, Case desk | `TABLES` in [analysis.py](../fraud_prevention_pipeline/analysis.py) | the Case desk creates these tables in its tests, and fills them with the results of a run |
| Simulator, Model watch | the HTTP API, with its own OpenAPI page | tests that start the real API |
| A scenario file, simulator | [scenario.schema.json](../contracts/scenario.schema.json) | a test that compares it with the code |
| Dashboard, scoring service | the API of a MageML service | a stand-in in the dashboard's tests, the real service in `make check` |

## Limits on disk and memory

A stack that somebody forgets on a laptop must not fill it. Each topic has a size limit, and all of them together stay below 3 GB. The Delta table keeps 30 days. The logs of a container stop at 30 MB. The monitoring and the case analysis forget their runs after two days and keep no outputs of their blocks.

Every container has a memory limit. DuckDB may use 400 MB inside the monitoring and inside the case analysis, and writes to disk what does not fit. In the Case desk it may use 300 MB. A run of the monitoring judges at most 14 days and 700,000 payments, so neither a long pause nor a large bank makes it larger. The case analysis learns from samples. They hold all suspicious payments, three of 100, so a bank with three times the cards needs more memory for them: 1.35 GB in place of 760 MB. Such a bank, with 60,000 cards, is the largest one that the simulator makes, because the limits were tested up to there.

If the computer itself runs out of memory, Linux ends one of the processes. [compose.yaml](../compose.yaml) tells it which ones to take first [[7](#references)]: the check, then the monitoring, the case analysis, the three web apps and Kafka UI. They repeat their work after a restart. Kafka, the streams, PostgreSQL and the simulator come last. Two tests on a machine with 4 GB took memory away for half a minute. With 1.7 GB less, Linux ended Kafka UI and the Case desk, and nothing else. With 2.4 GB less, it ended these, the other web apps, the monitoring and the case analysis, and after them the scoring and Kafka. Docker had them back within 15 seconds, apart from the dashboard. Linux had ended it in the middle of a start, and Docker gives up then. `make up` brought it back, and `make check` found every row.

## Who may do what

All ports listen on 127.0.0.1, so nobody else in the network reaches them. The same goes for an app that runs without a container. Inside, each part gets what it needs:

- The three MageML services ask for a token. One token reads, another one also changes.
- The Case desk adds decisions to the table `reviews` and keeps everything else in its schema `desk`. Like Model watch, it refuses changes that another web site sends.
- Model watch reads PostgreSQL over a connection that cannot write. It passes only listed requests on to the simulator, and refuses changes that another web site sends.
- The simulator refuses them too. All three answer only to the names in `ALLOWED_HOSTS`, `127.0.0.1` and `localhost` among them, because a web site can let its own name point to this computer and then counts as the same site [[8](#references)].
- Kafka UI is set to read only.
- Whoever reads the Delta table has it mounted read-only. Only the scoring service can write to it.

The tokens and the password come from `.env`. The defaults are safe on one computer and nowhere else. [Operations](operations.md#what-a-real-deployment-would-need) lists what a bank would add.

## When something breaks

`make bench` kills the containers one after the other while payments arrive. The [benchmarks](../benchmarks/README.md#what-a-crash-costs) show how it measures.

| What stops | Effect | What happens then |
| --- | --- | --- |
| Scoring service | 1.2 s without scores | Kafka drops the open transaction. The new process loads the profiles of the last commit and reads the batch again |
| Only its Python processes | 0.9 s without scores | The service ends before the next commit, and Docker starts it again. [When a worker dies](#when-a-worker-dies) has the reason |
| Simulator | 1.0 s without payments | It reads its clock from Kafka and goes on from there |
| PostgreSQL, for 20 s | alerts wait 17 to 28 s, scores do not | The alerts stay in Kafka until the table takes them. The web apps say that the database does not answer |
| Kafka | 13 s without scores | The broker starts in 12 s, and the streams find it within a second. Simulated time stands still until then |
| Monitoring service | no verdicts, and nothing else | The pages say that it is silent. After the restart the next run, at most a minute later, judges up to 14 waiting days. The verdicts are the same as without the pause |
| Case analysis | new alerts without the five views | The Case desk says that they come later. After the restart the next run, at most a minute later, takes up to 4,000 waiting alerts |
| A web app | no pages | The apps keep nothing themselves, so a restart is all they need |

Afterwards `make check` finds every payment, alert and report once.

## One implementation

The stream, the training, the monitoring, the case analysis, the web apps for analysts and the check import the same modules: [features.py](../fraud_prevention_pipeline/features.py), [scorecard.py](../fraud_prevention_pipeline/scorecard.py) and [explanations.py](../fraud_prevention_pipeline/explanations.py). With a copy in each place, the copies could drift apart, and the model would score numbers that it was not trained on. A fourth module, [risk.py](../fraud_prevention_pipeline/risk.py), defines what people see of a score: its level, and the percentage points of each reason.

Three more serve the case analysis and the Case desk. [usual.py](../fraud_prevention_pipeline/usual.py) holds the isolation forest as plain arrays, so the Case desk can ask it about a changed payment without the library that made it. [rules.py](../fraud_prevention_pipeline/rules.py) turns a rule into SQL for the lake and into a test for NumPy. [whatif.py](../fraud_prevention_pipeline/whatif.py) knows which details of a payment depend on each other.

## References

1. Apache Kafka, ["Design"](https://kafka.apache.org/42/design/design/), section "Message Delivery Semantics".
2. Delta Lake, ["Delta Transaction Log Protocol"](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#transaction-identifiers), section "Transaction Identifiers".
3. PostgreSQL Global Development Group, ["Character Types"](https://www.postgresql.org/docs/current/datatype-character.html), PostgreSQL Documentation.
4. M. Fowler, ["Tolerant Reader"](https://martinfowler.com/bliki/TolerantReader.html), 2011.
5. D. MacIver, Z. Hatfield-Dodds and others, ["Hypothesis: A new approach to property-based testing"](https://doi.org/10.21105/joss.01891), Journal of Open Source Software 4(43), 2019.
6. T. Akidau and others, ["The Dataflow Model"](https://doi.org/10.14778/2824032.2824076), Proceedings of the VLDB Endowment 8(12), 2015.
7. Linux manual, [proc_pid_oom_score_adj(5)](https://man7.org/linux/man-pages/man5/proc_pid_oom_score_adj.5.html).
8. C. Jackson, A. Barth, A. Bortz, W. Shao, D. Boneh, ["Protecting Browsers from DNS Rebinding Attacks"](https://doi.org/10.1145/1315245.1315298), ACM CCS, 2007.
