# Follow a payment through the system

In this tutorial you take one suspicious payment and find it in every part of the system: Kafka, the streams, PostgreSQL, the Delta table and the simulator that made it. It takes about 15 minutes.

Start the system with `make up` in the root folder and wait until the dashboard shows payments. Run the commands below in the same folder.

## The addresses

| Address | What you find |
| --- | --- |
| http://127.0.0.1:8501 | the dashboard of the analysts |
| http://127.0.0.1:8502 | Model watch: the monitoring, and the pages of the simulated bank |
| http://127.0.0.1:8080 | Kafka UI: topics, messages, consumer groups |
| http://127.0.0.1:8000/docs | the API of the simulator, to try in the browser |
| http://127.0.0.1:8090/v1/streams | the API of the live streams. It needs a token, see below |
| http://127.0.0.1:8091/v1/runs | the same for the monitoring: its last runs |

None of the pages asks you to sign in. They listen on your computer only.

## 1. Choose a payment

The review queue is in PostgreSQL. This command takes the open case with the largest expected loss:

```bash
PAYMENT=$(docker compose exec -T postgres psql -U fraud -At -c \
  "SELECT payment_id FROM review_queue WHERE is_open ORDER BY expected_loss DESC LIMIT 1")
echo $PAYMENT
```

The same payment is at the top of the page Review queue in the dashboard.

## 2. See its messages in Kafka

Open the alerts in [Kafka UI](http://127.0.0.1:8080/ui/clusters/fraud-prevention/all-topics/fraud-alerts/messages), paste the id into Search and press Enter. The plus sign opens a message. `reasons` has the sentences for the analyst, and `evidence` the points of every feature.

![The topic fraud-alerts in Kafka UI](../images/screenshots/kafka-ui.png)

The other topics show the way of a payment:

| Topic | What it carries |
| --- | --- |
| `payments` | the payments as the bank sends them |
| `scored-payments` | the same with 17 features and a score |
| `device-payments` | online payments, sorted by device to find bots |
| `fraud-alerts` | alerts of the scorecard and of the rule for bots |
| `fraud-reports` | what cardholders report, hours or days later |
| `refused-payments` | broken messages, each with a reason |

`refused-payments` is empty at first. Start the incident "Broken messages" on the [page Changes](http://127.0.0.1:8502/changes) of Model watch to fill it.

The page [Consumers](http://127.0.0.1:8080/ui/clusters/fraud-prevention/consumer-groups) has a group for each stream, with the number of messages that it has not read yet.

## 3. Watch the live streams

The five streams run in one container. Their service says how each of them is doing:

```bash
curl -s -H "Authorization: Bearer local-only-read" http://127.0.0.1:8090/v1/streams | python3 -m json.tool | less
```

`state` should be `running`, `messages_in` grows, and `lag` is what the stream has not finished yet. The page Streams of the dashboard shows the same numbers. To see the code behind them, [open the pipelines in the editor](pipelines.md).

## 4. Look into PostgreSQL

```bash
docker compose exec postgres psql -U fraud
```

Try these, and leave with `\q`:

```sql
\d
SELECT detector, count(*) FROM alerts GROUP BY detector;
SELECT event_time, amount, reasons FROM review_queue WHERE is_open ORDER BY expected_loss DESC LIMIT 5;
```

`alerts` and `fraud_reports` come from the streams, `reviews` from the analysts. The view `review_queue` puts them together.

## 5. Query the Delta table

The table holds every payment of the last 30 days with its features and its score. DuckDB is in the container of the dashboard. This shows the last payments of the card, with the suspicious one among them:

```bash
docker compose exec -T dashboard python - $PAYMENT <<'PYTHON'
import sys, duckdb
duckdb.sql("CREATE VIEW payments AS FROM delta_scan('/var/lib/lake/scored_payments')")
duckdb.sql(f"""
    SELECT event_time, amount, category, city, round(fraud_probability, 4) AS probability,
           payment_id = '{sys.argv[1]}' AS this_one
    FROM payments WHERE card_id = (FROM payments SELECT card_id WHERE payment_id = '{sys.argv[1]}')
    ORDER BY event_time DESC LIMIT 10
""").show()
PYTHON
```

## 6. Ask the simulator for the truth

A bank would now have to call the cardholder. Here you can ask the simulator, which knows every fraud and its scheme. It counts days from 5 January 2026, and each of them begins at four in the morning.

```bash
DAY=$(docker compose exec -T postgres psql -U fraud -At -c \
  "SELECT extract(day FROM event_time - timestamptz '2026-01-05 04:00+00') FROM review_queue WHERE payment_id = '$PAYMENT'")
curl -s "http://127.0.0.1:8000/days/$DAY?only_fraud=true&limit=1000" | tr '{' '\n' | grep $PAYMENT
```

The end of the line names the scheme. If nothing comes back, the payment was genuine and the alert false, like 64% of the alerts on the test days.

## Containers, logs and memory

```bash
docker compose ps
docker compose logs --follow scoring
docker stats
```

## When you are done

`make down` stops everything and keeps the data. `make clean` removes the data and the images too. Docker keeps the layers of the builds in a cache, which `docker builder prune` clears for all your projects.
