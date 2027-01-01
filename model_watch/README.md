# Model watch

A web app that shows whether the fraud scorecard still works, and what changed if it does not. Next to the monitor it has the simulated bank, where you cause the change yourself.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/screenshots/watch-overview-dark.png">
  <img alt="The overview on a day with a problem. The scorecard finds 32% of the reported fraud and 70% is usual. Three of four questions have the answer yes, and the fourth is red." src="../docs/images/screenshots/watch-overview-light.png">
</picture>

`make up` in the root folder starts it at http://127.0.0.1:8502.

| Page | What it answers |
| --- | --- |
| Overview | Is something wrong, since when, and what should I do? |
| Data | Did all payments arrive, with whole messages? |
| Inputs | Do payments look as they did when the scorecard was tested? |
| Score | Does it give the same scores and as many alerts? |
| Fraud found | Does it still find the fraud that cardholders report? |
| How a day is made | the simulated bank in five steps, with sliders that change a copy of it |
| Changes | what you changed, next to what the monitor noticed, and what became of every theft |
| Lessons | nine scenarios with a task and an answer, and a mystery |
| A cardholder | four weeks of one card, with the thefts that the bank does not see |

The first five belong to the monitor. They read the tables that the [monitoring pipelines](../docs/monitoring.md) write, and never the simulator. The others talk to the simulator, and [the lab](../docs/monitoring-lab.md) explains them. Without `SIMULATOR_URL` they are absent, as they would be at a real bank.

## Files

| Where | What it holds |
| --- | --- |
| `src/model_watch/app.py` | the addresses that the pages ask, and the headers that protect them |
| `store.py` | the SQL for the schema `monitoring`, over a connection that can only read |
| `truth.py` | joins every simulated theft with the alerts, for the page Changes |
| `web/pages/` | one module per page |
| `web/monitor.js`, `web/lab.js` | what the pages of the monitor share, and those of the bank |
| `web/truth.js` | the two charts of what no bank knows |
| `web/sources.js` | the sources under "Explain the charts" |
| `web/europe.json` | coastlines from [Natural Earth](https://www.naturalearthdata.com), public domain |

Styles, controls and charts come from the [web kit](../web_kit).

## Settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `POSTGRES_HOST`, `_PORT`, `_DB`, `_USER`, `_PASSWORD` | `127.0.0.1:5432`, database and user `fraud` | where the results are |
| `MONITORING_URL`, `MONITORING_TOKEN` | `http://127.0.0.1:8091` | the service that computes them, for its state and for a report of Evidently |
| `SIMULATOR_URL` | empty | the simulated bank |
| `DASHBOARD_PORT`, `DESK_PORT` | 8501, 8503 | for the links to the other apps |
| `HOST`, `PORT` | 127.0.0.1, 8502 | where the app listens. The image sets `HOST` to 0.0.0.0 |
| `ALLOWED_HOSTS` | `127.0.0.1,localhost` | the names under which it answers ([why](../docs/architecture.md#who-may-do-what)) |

## Develop

```bash
uv run model-watch
```

The pages come from the source folder, so a change in a script or a style shows after a reload. It needs a PostgreSQL. `compose.yaml` keeps PostgreSQL inside its network, so the easiest way is `docker compose up --build watch` after each change.

## Tests

```bash
uv run pytest
```

They need a PostgreSQL. `make test-postgres` in the root folder starts one in Docker. The tests fill it with the results of the real pipelines on a bank whose fraudsters learn (`tests/example.json.gz`, made by `make example`), start the real API of the simulator, and open every page in Chromium: light, dark and on a phone. A page fails its test if it reports an error, if it is wider than the screen, or if [axe-core](https://github.com/dequelabs/axe-core) finds a control without a name, a text with too little contrast or another breach of WCAG 2.2 AA.
