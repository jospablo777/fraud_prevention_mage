# Benchmarks

`make bench` measures speed, memory and crashes on a stack of its own, and writes [version-2.json](results/version-2.json). `make check` compares what the stores hold with what the simulation must have put there.

The numbers below are from 1 January 2027, with MageML 0.9.13 on an Apple M4 Pro whose Docker machine had 6 processors and 4 GB of memory. [Three studies](#the-studies) measure the monitoring, the case analysis and the tools for interpretation.

## Speed

At the start the simulator publishes six weeks of payments as fast as the stream takes them. One scoring service scored 1,951,290 payments in 81 seconds, or 24,199 per second. For each of them it loaded the profile of the card, computed 17 features, looked up the points and saved the new profile.

After that the payments flow at the pace of the simulation. The time to a score runs from the timestamp of the payment in Kafka to its score. The time to an alert ends when the row is in PostgreSQL.

| Payments per second | Score: median | 99% within | Alert: median | 95% within |
| ---: | ---: | ---: | ---: | ---: |
| 5 | 45 ms | 63 ms | 206 ms | 206 ms |
| 340 | 47 ms | 63 ms | 198 ms | 215 ms |
| 3,390 | 55 ms | 80 ms | 199 ms | 423 ms |

Only one alert fell into the 30 seconds of the first row.

## What a crash costs

The tool kills one container after the other while 340 payments arrive per second. It starts each of them again at once, except PostgreSQL, which stays away for 20 seconds.

| Container | Signal | Without scores | Longest wait for an alert |
| --- | --- | ---: | ---: |
| `scoring` | TERM | 1.2 s | 1.3 s |
| `scoring` | KILL | 1.4 s | 1.5 s |
| `simulator` | KILL | 2.6 s | 0.2 s |
| `postgres` | KILL | 0.2 s | 27.7 s |
| `broker` | KILL | 12.5 s | 12.7 s |

The gaps vary. In other runs the scoring service was back after 0.7 to 2.9 seconds, and an alert waited 22 to 28 seconds for PostgreSQL. The stream waits longer after each failed attempt, so it depends on when the next one falls.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/charts/crash-dark.svg">
  <img alt="How long payments wait for their score in the three seconds after the scoring service is killed or stopped. The first ones wait up to 1.37 and 1.15 seconds, and later ones about 50 milliseconds." src="../docs/images/charts/crash-light.svg">
</picture>

Each bar stands for the payments of a tenth of a second, and an orange one for a wait of more than 100 ms. The payments that arrive while the service is down wait for the new process, and those after them notice nothing.

The scoring service has a fixed name in its consumer groups, so Kafka gives the new process the partitions at once. Without that name Kafka waited 45 seconds for the process that had died.

Kafka itself needs 12 seconds to start again. The streams try to connect at least once a second, so they go on soon after that.

## Memory and disk

| Container | Peak | Limit | Image |
| --- | ---: | ---: | ---: |
| `scoring` | 774 MB | 1,536 MB | 484 MB |
| `broker` | 449 MB | 1,024 MB | |
| `simulator` | 204 MB | 384 MB | 261 MB |
| `postgres` | 91 MB | 256 MB | |
| `dashboard` | 310 MB | 768 MB | 772 MB |

The engine runs over 100 threads. Its two allocators spread them over up to 72 pools of memory, and each pool keeps blocks that are partly empty. The [Dockerfile](../fraud_prevention_pipeline/Dockerfile) limits both to two pools:

| Pools | Peak in the replay | In the two minutes after it | Payments per second |
| --- | ---: | ---: | ---: |
| up to 72 | 1,485 MB | 1,050 MB | 23,790 |
| 4 | 753 MB | 667 MB | 23,175 |

These two runs were separate from the one above. Speed differs by up to 5% between runs on the same settings.

The Delta table takes 249 MB for 1.4 million payments with their features. That includes the small files that wait an hour for their deletion. The four services wrote 1 MB of logs.

## Every row compared

`make bench` ends with the check, after all the crashes:

| | Expected | Stored | Missing | Repeated | Different |
| --- | ---: | ---: | ---: | ---: | ---: |
| Payments | 1,378,039 | 1,378,039 | 0 | 0 | 0 |
| Alerts | 11,128 | 11,128 | 0 | | |
| Reports | 3,081 | 3,081 | 0 | | |

The Delta table keeps 30 days, so the first row covers those.

The payments follow from the settings of the bank and from the incidents and changes that somebody started, so the tool can simulate the same days again. It runs the blocks of the pipeline on them in one process, without Kafka, and compares each payment with its 17 features and its score, each alert and each report. A payment that is missing, stored twice or compared with the wrong past counts as a problem, and the command ends with an error.

The check has found two defects that no unit test had seen. Five of 48,262 payments of a day were lost at the border between two batches of the simulator. And 4 of 10,195 alerts were missing after a replay in which the partitions of a topic ran too far apart ([order](../docs/architecture.md#order)).

## Against version 1

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/charts/versions-dark.svg">
  <img alt="Version 1 against version 2: 327 and 24,199 payments per second, 3,995 and 1,517 MB of images, 1,933 and 0.73 bytes of log per payment." src="../docs/images/charts/versions-light.svg">
</picture>

Version 1 was measured on the same laptop, with its published images and one container that read a backlog for 40 seconds ([version-1.json](results/version-1.json)). Its pipeline scored one message at a time and wrote its input and output to the log. It also did less: there was no memory of the cards, no alerts for analysts and no delivery guarantee.

Version 2 needs more memory. The pipeline of version 1 stayed at 318 MB. The scoring service remembers 20,000 cards, runs five streams and holds a part of the backlog.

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

It needs about 4 GB of memory for Docker and ten minutes. The stack has a project name, ports and volumes of its own. It can run next to `make up` if Docker has 6 GB, but then the two share the processors and every number gets worse. It removes everything afterwards except the images.

Single measurements work on the running system too:

| Command | What it measures |
| --- | --- |
| `docker compose run --rm bench check` | every row in the stores |
| `docker compose run --rm bench desk` | what the Case desk says about 20 cases, against the stores. The bank stands still meanwhile, and the last open case gets the decision "genuine" |
| `docker compose run --rm bench lesson 03-devices-go-missing silent_shops` | how long the monitoring needs to name the cause of a lesson. It starts the lesson in the running bank, which sends nine days at once |
| `docker compose run --rm bench replay` | the speed of the replay at the start |
| `docker compose run --rm bench latency --speed 600` | the time from a payment to its score and its alert. The bank runs at this speed for half a minute |
