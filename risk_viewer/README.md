# Dashboard

A Streamlit app for the analysts. It reads the Delta table with DuckDB, the alerts from PostgreSQL, and the state of the streams from the scoring service. It has what a bank has, so it knows nothing of the simulator. [Model watch](../model_watch) has the controls of the simulated bank, and says what is wrong with the model if something is.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/screenshots/review-dark.png">
  <img alt="The review queue. A payment of 1,198.78 euros made online in Ghent has a probability of fraud of 86.2%, and a chart shows how many points each reason adds." src="../docs/images/screenshots/review-light.png">
</picture>

| Page | What it answers |
| --- | --- |
| Overview | how many payments and alerts there are, and where |
| Review queue | which cases cost the most, why they were flagged, and what the card did before |
| How it decides | what the model has learned, and what it would say about a payment that you invent |
| Model health | what the monitoring says, how the reports of the last weeks compare with the test, and what another review cost would change |
| Streams | whether the streams keep up |

`make up` in the root folder starts it at http://127.0.0.1:8501.

## Files

| Where | What it holds |
| --- | --- |
| `src/risk_viewer/views/` | one module per page |
| `lake.py` | the SQL for the Delta table |
| `cases.py` | the review queue, the decisions and the verdict of the monitoring, in PostgreSQL |
| `services.py` | a client of the scoring service |
| `tables.py`, `playground.py` | the scorecard as curves, and payments to try |
| `charts.py` | every chart, in Altair |
| `land.json` | coastlines from [Natural Earth](https://www.naturalearthdata.com), public domain. `tools/land.py` made it |

The app imports `features.py`, `scorecard.py` and `explanations.py` from the [pipeline](../fraud_prevention_pipeline). The points that an analyst sees are therefore those of the stream.

## Tests

```bash
uv run pytest
```

They build a small Delta table and draw every page. The tests of the review queue need PostgreSQL. `make test-postgres` in the root folder starts one in Docker, runs all tests and removes it.
