# Payment simulator

This service simulates a bank with 20,000 cards and sends its payments and fraud reports to Kafka, as fast as you want time to pass. [The simulated bank](../docs/simulation.md) explains what it simulates and what was measured on real payments.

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

`make up` in the root folder starts it with the rest of the system. The API is at http://127.0.0.1:8000/docs.

| Request | What it does |
| --- | --- |
| `GET /status` | simulated time, speed, counters, incidents |
| `POST /stop`, `POST /start` | hold time and let it go on |
| `PUT /speed` | `{"speed": 300}` makes a day pass in five minutes |
| `POST /incidents` | starts a burst of attacks, for example `{"kind": "number_leak"}` |
| `GET /days/{day}` | a simulated day with the scheme behind each fraud |
| `GET /health`, `GET /metrics` | for Docker and Prometheus |

[settings.py](src/data_synthesizer/settings.py) lists the environment variables.

## Files

| File | What it holds |
| --- | --- |
| `world.py` | cities, shops and cardholders |
| `rhythm.py` | the hours of the day and the bursts |
| `purchases.py` | what cardholders buy |
| `attacks.py` | what fraudsters do, in six schemes |
| `reports.py` | who calls the bank, and when |
| `simulation.py` | puts a day together, incidents included |
| `chance.py` | random numbers that depend only on their purpose |
| `calibration.json` | what was measured on real payments |
| `outbox.py`, `publisher.py` | messages, and the transactions that send them with the clock |
| `runner.py`, `clock.py`, `api.py` | time, and the service around it |

## A scheme of your own

Add a `Scheme` to `SCHEMES` in `attacks.py`. Its two `chances` say how likely it is for an attack with small amounts and for one with large ones. Then run `make train` in the root folder and read what the scorecard makes of it in `ml_and_experimentation/reports/model.json`.

## Tests

```bash
uv run pytest
```

## Licence of the measurements

`calibration.json` contains the times and amounts of the frauds in the [ULB data set](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud), which its authors publish under the [Open Database License 1.0](https://opendatacommons.org/licenses/odbl/1-0/). The file is available under that licence. The code is under the MIT licence of this repository.
