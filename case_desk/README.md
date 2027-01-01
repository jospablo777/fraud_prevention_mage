# Case desk

A web app for fraud analysts. It shows which alert to look at first, why the scorecard flagged it, what would change the score, and how such cases ended. Then the analyst decides.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/screenshots/desk-case-dark.png">
  <img alt="A case. On the left the open cases, the red ones first. On the right a payment of €1,224 with a score of 82%, the answers of five other checks, and the reasons as red and green bars from one line." src="../docs/images/screenshots/desk-case-light.png">
</picture>

`make up` in the root folder starts it at http://127.0.0.1:8503. [Work a case](../docs/tutorials/work-a-case.md) is a tour of 15 minutes, and [From a score to a decision](../docs/interpretation.md) has the research and the measurements behind each part.

| Page | What it answers |
| --- | --- |
| Cases | Which case comes first, and is it fraud? |
| Patterns | What does the fraud of four weeks have in common, and which rule would catch it? |
| The model | What do the levels mean, and what does each value do to a score? |
| Specialists | Do different measures of importance agree, and where is the scorecard wrong? |
| Practice | How often am I right with the facts, with the score, and with the reasons? |

## Files

| Where | What it holds |
| --- | --- |
| `src/case_desk/app.py` | the addresses that the pages ask |
| `case.py`, `advice.py` | one case: score, reasons, answers of the other models, and what to check |
| `questions.py` | the scorecard, its eight versions and the newest forest in memory, for every "what if" |
| `queue.py` | the order of the cases and their filters |
| `store.py` | the SQL for PostgreSQL, and the tables of the schema `desk` |
| `lake.py` | the SQL for the Delta table: the card, its device, the shop, and the test of a rule |
| `bodies.py` | what a request may contain |
| `web/pages/`, `web/parts/` | one module per page, and one per part of a case |
| `web/desk.js` | names, colors and units that all pages share |
| `web/sources.js` | the sources under "Explain" |

Three modules of the [pipeline](../fraud_prevention_pipeline) do the work on a score. `explanations.py` writes the sentences, as in the stream. `risk.py` has the levels and the percentage points, as in the dashboard. `whatif.py` computes what would change the score, and belongs to this app alone. Styles, controls and charts come from the [web kit](../web_kit).

Red, amber and green stand for the risk, and red and green bars for what raises or lowers it. Violet and a diamond mark what is unusual. [Decisions](../docs/decisions.md#the-case-desk) has the reasons.

## Settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `POSTGRES_HOST`, `_PORT`, `_DB`, `_USER`, `_PASSWORD` | `127.0.0.1:5432`, database and user `fraud` | alerts, decisions, and the results of the case analysis |
| `LAKE_ROOT` | `/var/lib/lake` | the folder of the Delta table |
| `DASHBOARD_PORT`, `WATCH_PORT` | 8501, 8502 | for the links to the other apps |
| `HOST`, `PORT` | 127.0.0.1, 8503 | where the app listens. The image sets `HOST` to 0.0.0.0 |
| `ALLOWED_HOSTS` | `127.0.0.1,localhost` | the names under which it answers ([why](../docs/architecture.md#who-may-do-what)) |

## Develop

```bash
uv run case-desk
```

The pages come from the source folder, so a change in a script or a style shows after a reload. It needs a PostgreSQL and a Delta table. `compose.yaml` keeps PostgreSQL inside its network, so the easiest way is `docker compose up --build desk` after each change.

## Tests

```bash
uv run pytest
```

They need a PostgreSQL. `make test-postgres` in the root folder starts one in Docker. The tests fill it with alerts, reports and results that the real pipelines computed for one simulated bank (`tests/example.json.gz`, made by `make example`). They ask every address, decide cases, and open each page in Chromium: light, dark and on a phone. A page fails its test if it reports an error, if it is wider than the screen, or if [axe-core](https://github.com/dequelabs/axe-core) finds a breach of WCAG 2.2 AA.
