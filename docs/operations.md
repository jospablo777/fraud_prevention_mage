# Operations

## Start, stop, clean

You need Docker with 4 GB of memory and Compose 2.17 or newer. `make` is a convenience: `make -n up` prints the command behind a target.

| Command | What it does |
| --- | --- |
| `make up` | builds the images and starts everything |
| `make down` | stops the containers and keeps the data |
| `make clean` | removes containers, data and images. The build cache stays: `docker builder prune` clears it for all your projects |
| `make up SCENARIO=05-fraudsters-learn` | starts a new bank with a file of the folder [scenarios](../scenarios). A bank that has data ignores the file: run `make clean` first, or use the next command |
| `make scenario FILE=my-lesson.yaml` | takes the changes of a file to the running bank |
| `make logs` | follows the logs |
| `make check` | compares every stored row with the simulation |

The first start publishes six weeks of payments at once, so that the stream knows its cards. That takes about 90 seconds on a laptop with six processors for Docker. The monitoring then learns what is usual and judges the first two weeks, which it finishes four to five minutes after the start. The case analysis begins with the open alerts and has its answers about all others at about the same time. A simulated day passes in 24 minutes.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/first-start-dark.svg">
  <img alt="The first seven minutes. For a minute and a half the simulated bank sends six weeks at once and the scoring gives two million scores. Both are live after that. The monitoring learns what is usual and judges two weeks, and the case analysis takes first the open alerts and then all others. They finish after four to five minutes." src="images/diagrams/first-start-light.svg">
</picture>

All containers together used 3.2 GB of memory at most, measured with 4 GB for Docker during a first start, with every page of the apps opened, and during a skip of two weeks. `make check` takes another 0.5 GB.

## Settings

Copy `.env.example` to `.env` and change what you need. The most useful ones:

| Variable | Default | Meaning |
| --- | --- | --- |
| `SEED` | 1 | another number is another bank |
| `CARDS` | 20000 | 100 to 60,000, with at most 150,000 payments a day. [A larger bank](#a-larger-bank) needs more memory. With fewer than about 5,000, too little fraud is reported for the reference of the monitoring |
| `SPEED` | 60 | simulated seconds per second |
| `IMITATION` | 0.35 | how well fraudsters hide, 0 to 1 |
| `FRAUD_SHARE` | that of the real data | share of the payments that are fraud |
| `HISTORY_DAYS` | 42 | days published at the start. With fewer, the first week has more false alerts. With less than 28, the monitoring has to wait for its reference. Only the first start uses it |
| `LAKE_RETENTION_DAYS` | 30 | days kept in the Delta table. The monitoring needs 15 or more for its reference |
| `SCENARIO` | none | a file of the folder `scenarios`, without its ending. It describes the bank and its changes. Only the first start uses it |
| `ALERT_WEBHOOK_URL` | none | address to which every new alarm of the monitoring goes, as `{"text": "..."}` |
| `DASHBOARD_PORT` and others | 8501 | ports on your computer. `.env.example` has all of them |

A bank is fixed once its first payment is out. If you change its seed, cards or fraud later, the simulator refuses to go on and says so. Run `make clean` first.

### A larger bank

With `CARDS=60000` the bank makes 139,000 payments a day. Give Docker 6 GB for it. In a test with this size, all containers together used 4.9 GB at most. The first live payment came after five minutes, and the verdicts on two weeks and the answers about all alerts were there after ten. `make check` then found every row.

Three times the cards also bring three times the cases, about 600 a day.

## Look inside

Every port listens on 127.0.0.1 only.

| Where | What you find |
| --- | --- |
| http://127.0.0.1:8501 | the dashboard with the live numbers of the bank |
| http://127.0.0.1:8502 | Model watch: the [monitoring](monitoring.md) and the [lab](monitoring-lab.md) |
| http://127.0.0.1:8503 | the [Case desk](interpretation.md), where analysts decide about alerts |
| http://127.0.0.1:8080 | Kafka UI: topics, messages, consumer groups |
| http://127.0.0.1:8000/docs | the API of the simulator, to try in the browser |
| http://127.0.0.1:8000/metrics | counters of the simulator for Prometheus |
| http://127.0.0.1:8090/metrics | those of the streams |
| http://127.0.0.1:8091/metrics | those of the monitoring |
| http://127.0.0.1:8092/metrics | those of the case analysis |
| http://localhost:6789 | the MageML editor, after `make editor`. Sign in as `admin@admin.com` with the password `admin` |

Three tutorials show how to use them:

- [Work a case](tutorials/work-a-case.md) as an analyst, from the list to the decision.
- [Explore the streaming pipelines](tutorials/pipelines.md) in the editor.
- [Follow a payment through the system](tutorials/follow-a-payment.md), with the commands for the streams, PostgreSQL and the Delta table.

## Change the cost of a review

The page Model health of the dashboard does this, and so does the API. The change applies to the next batch of payments, without a restart. The service keeps who changed it, when and why.

```bash
curl -X PUT http://127.0.0.1:8090/v1/streams/score_payments/broadcast/review_cost \
  -H "Authorization: Bearer local-only" -H "Content-Type: application/json" \
  -d '{"value": 8, "by": "your name", "reason": "fewer analysts this week"}'
```

`make check` asks for a stack that still has the cost of the scorecard, because it computes the alerts with that one. The monitoring notices the change as well. It says on every day that the alerts follow another cost than those of its reference.

## Release a new scorecard

1. Raise `VERSION` in [train.py](../ml_and_experimentation/src/fraud_ml/train.py). The monitoring sets a new reference for each version.
2. Run `make train`. It writes the scorecard with its eight versions, the second model, their reports and the samples for the tests.
3. Compare the results in [model.json](../ml_and_experimentation/reports/model.json) with the committed ones: `git diff ml_and_experimentation/reports`.
4. Run `make test`.
5. Run `make up`. It builds the images again and replaces the containers that changed.

The monitoring scores the payments in the lake again and sets a reference for the new version. An alert keeps the score with which it was raised. If today's scorecard gives another one, the Case desk shows both.

The profiles of the cards survive a new scorecard. If you change what [features.py](../fraud_prevention_pipeline/features.py) stores in a profile, run `make clean` before `make up`, because the old profiles no longer fit.

## Housekeeping of the lake

`maintain_lake` runs every ten minutes. To run it at once:

```bash
curl -X POST -H "Authorization: Bearer local-only" \
  "http://127.0.0.1:8090/v1/pipelines/maintain_lake/runs?wait=60&output=maintain_lake"
```

The answer says how many days and files the table has, and what was merged and deleted.

## Housekeeping of the monitoring

Its pipelines look for work every minute. To see what they did last:

```bash
curl -s -H "Authorization: Bearer local-only-read" "http://127.0.0.1:8091/v1/runs?limit=6" | python3 -m json.tool
```

To judge the last week again, for example after a change of a limit, delete its verdicts:

```bash
docker compose exec postgres psql -U fraud -c "
  DELETE FROM monitoring.days WHERE day > (SELECT max(day) FROM monitoring.days) - 7"
```

After some months a harmless finding about moved inputs can stay, because [the reference is old](monitoring.md#the-reference). This sets a new one:

```bash
docker compose exec postgres psql -U fraud -c "
  DELETE FROM monitoring.reference;
  DELETE FROM monitoring.days WHERE day >= (SELECT max(day) FROM monitoring.days) - 21"
```

Within a minute the service takes the oldest week in the Delta table that has a whole week before it, and after three or four more it has judged the three weeks since then again. Look at the page "Fraud found" first. A change of the last months belongs to the new reference, and nobody hears of it any more.

The next run writes new ones, up to 14 days at a time. A problem keeps its first day, so nobody gets a second message about it. Days that have left the Delta table, which holds 30, cannot be judged again.

## Housekeeping of the case analysis

Its four pipelines look for work every minute, too. The address for their last runs is that of the monitoring with port 8092.

An open case gets new answers once a day, and keeps its first label "unusual". This renews the answers of all cases, for example after a change of the second model:

```bash
docker compose exec postgres psql -U fraud -c "UPDATE analysis.cases SET compared_until = NULL"
```

Each run renews up to 4,000 cases, the newest first, and took six seconds. The pages show the old answers until then. An alert that only the rule against bots has raised needs its payment from the Delta table. Once that is gone, after 30 days, its case stays as it is, and the desk cannot open it any more either. Deleting the rows would lose labels: the service keeps three forests, and none of them knows the days of older cases.

## When something is wrong

| What you see | Why | What to do |
| --- | --- | --- |
| `make up` stops with "port is already allocated" | another program uses the port | set the port in `.env` |
| The clock of the simulated bank says "Waits for the scoring" | the scoring service is down or still starting | `docker compose logs scoring` |
| Model watch says "The monitoring itself has a problem" | its service stopped, or a block raised an error | `docker compose logs monitoring` |
| Model watch still has no verdict after five minutes | with `HISTORY_DAYS` below 28 the stream knows the cards too little. The monitoring waits until three weeks are over and takes the seven days after them as its reference | skip a week on the page Changes, up to four times |
| The same with fewer than 5,000 `CARDS` | the reference needs 50 payments that were reported as fraud | `make clean`, and a larger bank |
| The Case desk says that an answer is not there yet | the case analysis is still at work, or it stopped | wait a minute, then `docker compose logs analysis` |
| The Case desk has no history of a card | the Delta table does not exist yet, or the payment is older than 30 days | wait until the first payments are stored |
| The simulator reports "payments of another simulation" | the bank's settings changed, the data did not | `make clean`, or the old settings |
| A container ends with exit code 137 | Docker ran out of memory | give Docker more of it, or set fewer `CARDS`. After a skip of two weeks, wait for the verdicts before `make check`. Docker starts the container again, except if it ended during a start. Then `make up` does |
| `scoring` starts again and again | a stream stops at the same message each time | [see below](#scoring-starts-again-and-again) |
| `refused-payments` or `refused-reports` fills | a producer breaks the contract | read the reasons in Kafka UI. A refused report has its reason in the header `mage-error` |

### Scoring starts again and again

`docker compose logs scoring` names the stream and the error. No payment is lost meanwhile. They wait in Kafka, for a day at most.

If the error comes from the code of a block, fix it and run `make up`. The stream goes on with the same message.

If the log says that the Python process stopped, and the container has memory left, then a message ended the process while it was read. JSON with more than 10,000 levels does this, and so does a number with more than 4,300 digits. No block has seen the message by then, so none could refuse it. Only the bank can write to this topic, so the first question is who sent it. To go on behind it:

1. Stop the service and ask for the position of each partition:

   ```bash
   docker compose stop scoring
   docker compose exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:29092 \
     --group score-payments --describe
   ```

2. Open the topic `payments` in Kafka UI, look from that position on for the message, which is much larger than the others, and note its partition and offset.
3. Set the position to the next offset, here 651354 of partition 0, and start the service. Kafka refuses the first command while it counts the stopped service as a member of the group, which takes up to 45 seconds.

   ```bash
   docker compose exec broker /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:29092 \
     --group score-payments --topic payments:0 --reset-offsets --to-offset 651354 --execute
   docker compose up -d scoring
   ```

The payments between the old position and the message are skipped as well. `make check` counts them.

## What a real deployment would need

This stack runs on one computer and holds invented data. A bank would need at least three brokers, TLS and accounts for every connection, a vault for the secrets, a login for the analysts, backups of PostgreSQL and of the stream's state, and more than one instance of the scoring service. MageML keeps the state in an object store for that case.
