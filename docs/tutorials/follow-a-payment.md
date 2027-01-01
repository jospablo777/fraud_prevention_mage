# Follow a payment through the system

In this tutorial you take one suspicious payment and find it in every part of the system: the Case desk, Kafka, the streams, PostgreSQL, the Delta table and the simulator that made it. It takes about 15 minutes.

Start the system with `make up` in the root folder and wait until the Case desk shows cases. Run the commands below in the same folder.

## The addresses

| Address | What you find |
| --- | --- |
| http://127.0.0.1:8503 | the Case desk, where analysts decide about alerts |
| http://127.0.0.1:8501 | the dashboard with the live numbers of the bank |
| http://127.0.0.1:8502 | Model watch: the monitoring, and the pages of the simulated bank |
| http://127.0.0.1:8080 | Kafka UI: topics, messages, consumer groups |
| http://127.0.0.1:8000/docs | the API of the simulator, to try in the browser |
| http://127.0.0.1:8090/v1/streams | the API of the live streams. It needs a token, see below |
| http://127.0.0.1:8091/v1/runs | the same for the monitoring: its last runs |
| http://127.0.0.1:8092/v1/runs | the last runs of the case analysis |

None of the pages asks you to sign in. They listen on your computer only.

## 1. Choose a payment

The Case desk sorts the open cases: the red ones first, and among them the largest expected loss. It gives its list as JSON too. This command takes the first case:

```bash
PAYMENT=$(curl -s http://127.0.0.1:8503/api/queue |
  python3 -c "import json, sys; print(json.load(sys.stdin)['cases'][0]['payment_id'])")
echo "http://127.0.0.1:8503/?case=$PAYMENT"
```

Open the address that it prints. [Work a case](work-a-case.md) explains what is on that page. Here the question is where it comes from.

## 2. See its messages in Kafka

Open the alerts in [Kafka UI](http://127.0.0.1:8080/ui/clusters/fraud-prevention/all-topics/fraud-alerts/messages), paste the id into Search and press Enter. The plus sign opens a message. `reasons` has the sentences for the analyst, and `evidence` the points of every feature.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/screenshots/kafka-ui-dark.png">
  <img alt="The topic fraud-alerts in Kafka UI. A search has found one alert, and the opened message shows the payment, its probability, the reasons and the points." src="../images/screenshots/kafka-ui-light.png">
</picture>

The other topics show the way of a payment:

| Topic | What it carries |
| --- | --- |
| `payments` | the payments as the bank sends them |
| `scored-payments` | the same with 17 features and a score |
| `device-payments` | online payments, sorted by device to find bots |
| `fraud-alerts` | alerts of the scorecard and of the rule for bots |
| `fraud-reports` | what cardholders report, hours or days later |
| `refused-payments` | broken payments, each with a reason |
| `refused-reports` | broken reports, with the reason in a header |

The last two are empty at first. Start the incident "Broken messages" on the [page Changes](http://127.0.0.1:8502/changes) of Model watch to fill `refused-payments`.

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

Three more schemas belong to the other services: `analysis` to the case analysis, `desk` to the Case desk and `monitoring` to the monitoring. This asks the first one what it knows about your payment. Run it in the shell:

```bash
docker compose exec -T postgres psql -U fraud -c "
  SELECT unusual ->> 'label' AS unusual,
         round((second_opinion ->> 'probability')::numeric, 3) AS second_model,
         similar_cases ->> 'fraud' AS fraud_of_20_similar, explained_at
  FROM analysis.cases WHERE payment_id = '$PAYMENT'"
```

The pipeline `explain_cases` wrote this row. It starts every minute, and is done within seconds.

## 5. Query the Delta table

The table holds every payment of the last 30 days with its features and its score. DuckDB is in the container of the dashboard. This shows the suspicious payment and the nine others of the card that are closest to it in time:

```bash
docker compose exec -T dashboard python - $PAYMENT <<'PYTHON'
import sys, duckdb
duckdb.sql("CREATE VIEW payments AS FROM delta_scan('/var/lib/lake/scored_payments')")
duckdb.sql(f"""
    SELECT p.event_time, p.amount, p.category, p.city,
           round(p.fraud_probability, 4) AS probability, p.payment_id = this.payment_id AS this_one
    FROM payments AS p JOIN payments AS this USING (card_id)
    WHERE this.payment_id = '{sys.argv[1]}'
    ORDER BY abs(epoch(p.event_time) - epoch(this.event_time)) LIMIT 10
""").order("event_time").show()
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

Ctrl+C ends the last two. Docker Compose 2.39 [needs it twice](https://github.com/docker/compose/issues/13118) to end a log.

## When you are done

`make down` stops everything and keeps the data. `make clean` removes the data and the images too. Docker keeps the layers of the builds in a cache, which `docker builder prune` clears for all your projects.
