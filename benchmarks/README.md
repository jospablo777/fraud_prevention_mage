# Benchmarks

`make bench` measures speed, memory and crashes on a stack of its own, and writes [version-2.json](results/version-2.json). `make check` compares what the stores hold with what the simulation must have put there.

The numbers below are from 1 January 2027, with MageML 0.9.13 on an Apple M4 Pro whose Docker machine had 6 processors and 4 GB of memory. [Three studies](#the-studies) measure the monitoring, the case analysis and the tools for interpretation.

## Speed

At the start the simulator publishes six weeks of payments as fast as the stream takes them. One scoring service scored 1,951,290 payments in 78 seconds, or 25,160 per second. For each of them it loaded the profile of the card, computed 17 features, looked up the points and saved the new profile.

After that the payments flow at the pace of the simulation. The time to a score runs from the timestamp of the payment in Kafka to its score. The time to an alert ends when the row is in PostgreSQL.

| Payments per second | Score: median | 99% within | Alert: median | 95% within |
| ---: | ---: | ---: | ---: | ---: |
| 5 | 44 ms | 61 ms | 208 ms | 208 ms |
| 340 | 47 ms | 63 ms | 189 ms | 210 ms |
| 3,390 | 55 ms | 81 ms | 197 ms | 433 ms |

Only two alerts fell into the 30 seconds of the first row.

## What a crash costs

The tool kills one container after the other while 340 payments arrive per second. It starts each of them again at once, except PostgreSQL, which stays away for 20 seconds. The third row kills only the Python processes that run the blocks, as Linux does when a container has no memory left. The service then ends by itself, and Docker starts it again.

| Container | Signal | Without scores | Longest wait for an alert |
| --- | --- | ---: | ---: |
| `scoring` | TERM | 1.1 s | 1.2 s |
| `scoring` | KILL | 1.2 s | 1.5 s |
| `scoring`, its Python processes | KILL | 0.9 s | 0.9 s |
| `simulator` | KILL | 1.0 s | 0.2 s |
| `postgres` | KILL | 0.2 s | 17.5 s |
| `broker` | KILL | 12.7 s | 0.2 s |

The gaps vary. Over all runs the scoring service was back after 0.7 to 2.9 seconds and the simulator after 1.0 to 2.6 seconds, and an alert waited 17 to 28 seconds for PostgreSQL. The stream waits longer after each failed attempt, so it depends on when the next one falls. None of the payments that waited for Kafka in this run became an alert. In the run before, one did and waited 12.7 seconds.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/charts/crash-dark.svg">
  <img alt="How long payments wait for their score in three cases: the Python processes of the scoring service are killed, its container is killed, or it is stopped in order. The first payments wait up to 0.90, 1.20 and 1.06 seconds, and those after the first 1.3 seconds about 50 milliseconds." src="../docs/images/charts/crash-light.svg">
</picture>

Each bar stands for the payments of a tenth of a second, and an orange one for a wait of more than 100 ms. The payments that arrive while the service is down wait for the new process. Those after them get their score as fast as before.

The scoring service has a fixed name in its consumer groups, so Kafka gives the new process the partitions at once. Without that name Kafka waited 45 seconds for the process that had died.

Kafka itself needs 12 seconds to start again. The streams try to connect at least once a second, so they go on soon after that.

## Memory and disk

| Container | Peak in the replay | Peak with live payments | Limit |
| --- | ---: | ---: | ---: |
| `scoring` | 641 MB | 556 MB | 2,147 MB |
| `broker` | 543 MB | 562 MB | 1,074 MB |
| `simulator` | 160 MB | 164 MB | 805 MB |
| `postgres` | 99 MB | 105 MB | 268 MB |

The tool looks every two seconds and misses shorter peaks. [Components](../docs/components.md) lists the most that each of the ten containers needed in longer runs, measured 14 times a second, and the sizes of their images. Docker counts limits in binary units: `2g` in [compose.yaml](../compose.yaml) are 2,147 MB.

The engine runs over 100 threads. Its two allocators spread them over up to 72 pools of memory, and each pool keeps blocks that are partly empty. The [Dockerfile](../fraud_prevention_pipeline/Dockerfile) limits both to two pools:

| Pools | Peak in the replay | Peak in the minute after it | Payments per second |
| --- | ---: | ---: | ---: |
| up to 72 | 1,193 MB | 1,023 MB | 25,478 |
| 4 | 682 MB | 601 MB | 25,535 |

Each number is the middle one of three starts from empty volumes, made in turn. The peak in the replay stayed within 3% of it, and the speed within 2%.

The Delta table takes 264 MB for 1.4 million payments with their features. That includes the small files that wait an hour for their deletion. The four services wrote 1 MB of logs.

## Every row compared

`make bench` ends with the check, after all the crashes:

| | Expected | Stored | Missing | Repeated | Different |
| --- | ---: | ---: | ---: | ---: | ---: |
| Payments | 1,400,705 | 1,400,705 | 0 | 0 | 0 |
| Alerts | 11,187 | 11,187 | 0 | | |
| Reports | 3,107 | 3,107 | 0 | | |

The Delta table keeps 30 days, so the first row covers those.

The payments follow from the settings of the bank and from the incidents and changes that somebody started, so the tool can simulate the same days again. It runs the blocks of the pipeline on them in one process, without Kafka, and compares each payment with its 17 features and its score, each alert and each report. A payment that is missing, stored twice or compared with the wrong past counts as a problem, and the command ends with an error.

The check has found two defects that no unit test had seen. Five of 48,262 payments of a day were lost at the border between two batches of the simulator. And 4 of 10,195 alerts were missing after a replay in which the partitions of a topic ran too far apart ([order](../docs/architecture.md#order)).

## Against version 1

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/charts/versions-dark.svg">
  <img alt="Version 1 against version 2: 327 and 25,160 payments per second, 3,995 and 1,539 MB of images, 1,933 and 0.73 bytes of log per payment." src="../docs/images/charts/versions-light.svg">
</picture>

Version 1 was measured on the same laptop, with its published images and one container that read a backlog for 40 seconds ([version-1.json](results/version-1.json)). Its pipeline scored one message at a time and wrote its input and output to the log. It also did less: there was no memory of the cards, no alerts for analysts and no delivery guarantee.

Version 2 needs more memory. The pipeline of version 1 stayed at 334 MB. The scoring service remembers 20,000 cards, runs five streams and holds a part of the backlog.

## The studies

These three ask how good the models and their explanations are. They simulate banks of their own and need no running system. The first two start a PostgreSQL in Docker and need 10 and 9 GB of memory on the computer.

| Command | Question | Time | Results |
| --- | --- | ---: | --- |
| `make bench-monitor` | How soon does the monitoring find each of twelve changes, and how often does it call without one? | 20 minutes | [Monitoring](../docs/monitoring.md#how-well-it-works) |
| `make bench-cases` | What do five more answers add to a score, and do they hold a week later? | 4 minutes | [From a score to a decision](../docs/interpretation.md) |
| `make tools` | What do CatBoost's tools for interpretation cost, and where do they disagree? | 6 minutes | [What CatBoost can tell about a model](../docs/catboost.md) |

## Run it yourself

```bash
make bench
```

It needs about 4 GB of memory for Docker and twelve minutes. The stack has a project name, ports and volumes of its own. It can run next to `make up` if Docker has 6 GB, but then the two share the processors and every number gets worse. It removes everything afterwards except the images.

Single measurements work on the running system too:

| Command | What it measures |
| --- | --- |
| `docker compose run --rm bench check` | every row in the stores |
| `docker compose run --rm bench desk` | what the Case desk says about 20 cases, against the stores. The bank stands still meanwhile, and the last open case gets the decision "genuine" |
| `docker compose run --rm bench lesson 03-devices-go-missing silent_shops` | how long the monitoring needs to name the cause of a lesson. It starts the lesson in the running bank, which sends nine days at once. Findings on the days before count as problems |
| `docker compose run --rm bench replay` | the speed of the replay at the start |
| `docker compose run --rm bench latency --speed 600` | the time from a payment to its score and its alert. The bank runs at this speed for half a minute |
