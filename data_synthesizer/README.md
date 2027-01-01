# Payment simulator

This service simulates a bank with 20,000 cards and sends its payments and fraud reports to Kafka, as fast as you want time to pass. The bank can change while it runs: prices rise, thieves learn, a shop sends broken messages. [The simulated bank](../docs/simulation.md) explains what it simulates and what was measured on real payments, and [The monitoring lab](../docs/monitoring-lab.md) has the changes.

## Look at a day without Kafka

```bash
uv run python -c "
from data_synthesizer.simulation import Simulation

bank = Simulation(seed=1)
day = bank.payments(56)
print(len(day), 'payments,', day.is_fraud.sum(), 'of them fraud')
for payment in day[day.is_fraud][:3].messages(bank.world):
    print(payment)
"
```

The same seed and day give the same payments every time, on ARM and on Intel processors.

## Run the service

`make up` in the root folder starts it with the rest of the system. The web app [Model watch](../model_watch) at http://127.0.0.1:8502 has pages for it. They use this API, which http://127.0.0.1:8000/docs describes in full:

| Request | What it does |
| --- | --- |
| `GET /status` | simulated time, speed, counters, incidents and changes |
| `POST /stop`, `POST /start` | hold time and let it go on |
| `PUT /speed` | `{"speed": 300}` makes a day pass in five minutes |
| `POST /skip` | `{"days": 7}` sends a week at full speed |
| `POST /incidents` | starts a burst of attacks, for example `{"kind": "number_leak"}` |
| `POST /changes` | starts a change that lasts, for example `{"kind": "price_rise", "strength": 0.5}` |
| `POST /changes/{number}/end`, `POST /calm` | end one change, or all of them, with the next day |
| `POST /scenario`, `GET /scenario` | load a [scenario file](../docs/monitoring-lab.md#change-the-bank-with-a-file), and write this bank as one |
| `POST /preview` | what a change would do to a day, without starting it |
| `GET /days/{day}`, `GET /cardholders/{card}` | a simulated day, or four weeks of a card, with the scheme behind each fraud. Both take a number, such as 56, or 10737 for `card-10737` |
| `GET /health`, `GET /metrics` | for Docker and Prometheus |

[settings.py](src/data_synthesizer/settings.py) lists the environment variables.

## Files

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../docs/images/diagrams/bank-service-dark.svg">
  <img alt="The simulator is one process. The runner moves the clock, the simulation makes a day from purchases, attacks, faults and reports, the outbox sorts its messages by time, and the publisher sends them to Kafka together with the clock." src="../docs/images/diagrams/bank-service-light.svg">
</picture>

| File | What it holds |
| --- | --- |
| `world.py` | cities, shops and cardholders |
| `rhythm.py` | the hours of the day and the bursts |
| `purchases.py` | what cardholders buy |
| `attacks.py` | what fraudsters do, in six schemes |
| `faults.py` | what goes wrong with a message on its way |
| `reports.py` | who calls the bank, and when |
| `changes.py` | twelve changes of the bank, and how far each one has come on a day |
| `simulation.py` | puts a day together, with its incidents and changes |
| `scenario.py` | reads and writes scenario files, and makes their JSON Schema |
| `chance.py` | random numbers that depend only on their purpose |
| `calibration.json` | what was measured on real payments |
| `outbox.py`, `publisher.py` | messages, and the transactions that send them with the clock |
| `runner.py`, `clock.py`, `api.py` | time, and the service around it |
| `lab.py`, `studio.py` | the requests behind the pages of the lab, and the numbers of its charts |

## A scheme of your own

Add a `Scheme` to `SCHEMES` in `attacks.py`. Its two `chances` say how likely it is for an attack with small amounts and for one with large ones. Then run `make train` in the root folder and read what the scorecard makes of it in `ml_and_experimentation/reports/model.json`.

## Tests

```bash
uv run pytest
```

## License of the measurements

`calibration.json` contains the times and amounts of the frauds in the [ULB data set](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud), which its authors publish under the [Open Database License 1.0](https://opendatacommons.org/licenses/odbl/1-0/). The file is available under that license. The code is under the MIT license of this repository.
