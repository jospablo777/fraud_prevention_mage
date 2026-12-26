# Operations

## Start, stop, clean

You need Docker with 4 GB of memory and Compose 2.17 or newer. `make` is a convenience: `make -n up` prints the command behind a target.

| Command | What it does |
| --- | --- |
| `make up` | builds the images and starts everything |
| `make down` | stops the containers and keeps the data |
| `make clean` | removes containers, data and images |
| `make logs` | follows the logs |
| `make check` | compares every stored row with the simulation |

The first start publishes six weeks of payments at once, so that the stream knows its cards. That takes about 90 seconds on a laptop with six processors for Docker. After that a simulated day passes in 24 minutes.

## Settings

Copy `.env.example` to `.env` and change what you need. The most useful ones:

| Variable | Default | Meaning |
| --- | --- | --- |
| `SEED` | 1 | another number is another bank |
| `CARDS` | 20000 | more cards need more memory in the scoring service |
| `SPEED` | 60 | simulated seconds per second |
| `IMITATION` | 0.35 | how well fraudsters hide, 0 to 1 |
| `FRAUD_SHARE` | that of the real data | share of the payments that are fraud |
| `HISTORY_DAYS` | 42 | days published at the start. With fewer, the first week has more false alerts |
| `LAKE_RETENTION_DAYS` | 30 | days kept in the Delta table |
| `DASHBOARD_PORT` and others | 8501 | ports on your computer |

A bank is fixed once its first payment is out. If you change its seed, cards or fraud later, the simulator refuses to go on and says so. Run `make clean` first.

## Look inside

Every port listens on 127.0.0.1 only.

| Where | What you find |
| --- | --- |
| http://127.0.0.1:8501 | the dashboard |
| http://127.0.0.1:8080 | Kafka UI: topics, messages, consumer groups |
| http://127.0.0.1:8000/docs | the API of the simulator, to try in the browser |
| http://127.0.0.1:8000/days/57?only_fraud=true | the frauds of a simulated day, each with its scheme |
| http://127.0.0.1:8000/metrics | counters of the simulator for Prometheus |
| http://127.0.0.1:8090/metrics | those of the streams |

The state of the streams, with their lag:

```bash
curl -H "Authorization: Bearer local-only-read" http://127.0.0.1:8090/v1/streams
```

The open cases in PostgreSQL:

```bash
docker compose exec postgres psql -U fraud -c \
  "SELECT event_time, amount, expected_loss, reasons FROM review_queue WHERE is_open ORDER BY expected_loss DESC LIMIT 5"
```

The scored payments, with DuckDB in the dashboard's container:

```bash
docker compose exec dashboard python -c "
import duckdb
print(duckdb.sql(\"\"\"
    SELECT event_date, count(*) AS payments, count(*) FILTER (is_alert) AS alerts
    FROM delta_scan('/var/lib/lake/scored_payments') GROUP BY 1 ORDER BY 1 DESC LIMIT 7
\"\"\"))"
```

## Change the cost of a review

The page Model health does this, and so does the API. The change applies to the next batch of payments, without a restart. The service keeps who changed it, when and why.

```bash
curl -X PUT http://127.0.0.1:8090/v1/streams/score_payments/broadcast/review_cost \
  -H "Authorization: Bearer local-only" -H "Content-Type: application/json" \
  -d '{"value": 8, "by": "your name", "reason": "fewer analysts this week"}'
```

`make check` asks for a stack that still has the cost of the scorecard, because it computes the alerts with that one.

## Release a new scorecard

1. Run `make train`. It writes the scorecard, its report and the samples for the tests.
2. Compare the results in [model.json](../ml_and_experimentation/reports/model.json) with the committed ones: `git diff ml_and_experimentation/reports`.
3. Run `make test`.
4. Run `make up`. It builds the images again and replaces the containers that changed.

The profiles of the cards survive a new scorecard. If you change what [features.py](../fraud_prevention_pipeline/features.py) stores in a profile, run `make clean` before `make up`, because the old profiles no longer fit.

## Housekeeping of the lake

`maintain_lake` runs every ten minutes. To run it at once:

```bash
curl -X POST -H "Authorization: Bearer local-only" \
  "http://127.0.0.1:8090/v1/pipelines/maintain_lake/runs?wait=60&output=maintain_lake"
```

The answer says how many days and files the table has, and what was merged and deleted.

## When something is wrong

| What you see | Why | What to do |
| --- | --- | --- |
| `make up` stops with "port is already allocated" | another program uses the port | set the port in `.env` |
| The simulator page says that the scoring is far behind | the scoring service is down or still starting | `docker compose logs scoring` |
| The simulator reports "payments of another simulation" | the bank's settings changed, the data did not | `make clean`, or the old settings |
| A container ends with exit code 137 | Docker ran out of memory | give Docker 4 GB, or set fewer `CARDS` |
| `scoring` is unhealthy and the log names a block | the code of a block failed, and the stream stopped before the payment | fix it and run `make up`. The stream goes on with the same payment |
| `refused-payments` fills | a producer breaks the contract | read the reasons in Kafka UI |

## What a real deployment would need

This stack runs on one computer and holds invented data. A bank would need at least three brokers, TLS and accounts for every connection, a vault for the secrets, a login for the analysts, backups of PostgreSQL and of the stream's state, and more than one instance of the scoring service. MageML keeps the state in an object store for that case.
