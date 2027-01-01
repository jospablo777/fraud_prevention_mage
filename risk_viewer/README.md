# Dashboard

A Streamlit app that shows the bank live. It reads the Delta table with DuckDB, the alerts from PostgreSQL, and the state of the streams from the scoring service. It has what a bank has, and no connection to the simulator. Two other apps go deeper: the [Case desk](../case_desk) into one alert, and [Model watch](../model_watch) into the state of the model. Model watch also has the controls of the simulated bank.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/screenshots/review-dark.png">
  <img alt="The review queue, with the red cases first. An online payment of 1,014.66 euros in Mexico City has a probability of fraud of 99.9%, shown in red on a traffic light. Bars show how many percentage points each reason raised or lowered it." src="../docs/images/screenshots/review-light.png">
</picture>

| Page | What it answers |
| --- | --- |
| Overview | how many payments and alerts there are, and where |
| Review queue | which cases come first, why they were flagged, and what the card did before |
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
| `charts.py` | every chart, in Altair, and the colors |
| `panels.py`, `panels.css` | the traffic light with the probability, and the bars of the reasons |
| `land.json` | coastlines from [Natural Earth](https://www.naturalearthdata.com), public domain. `tools/land.py` made it |

The app imports `features.py`, `scorecard.py`, `explanations.py` and `risk.py` from the [pipeline](../fraud_prevention_pipeline). The reasons that an analyst sees are therefore those of the stream.

Green, amber and red stand for a low, medium and high probability, and a red or green bar for a reason that raises or lowers it. Blue is for payments and orange for alerts. [Decisions](../docs/decisions.md#what-an-analyst-sees) explains the edges, the percentage points and the bars, and lists the research.

## Tests

```bash
uv run pytest
```

They build a small Delta table and draw every page. The tests of the review queue need PostgreSQL. `make test-postgres` in the root folder starts one in Docker, runs all tests and removes it.
