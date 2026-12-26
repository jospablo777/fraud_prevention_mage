# Model card: fraud scorecard 2.0.0

| | |
| --- | --- |
| Gives | the probability that a card payment is fraud |
| Kind of model | a sum of 17 curves and 8 tables of pairs, known as an explainable boosting machine |
| Trained on | days 0 to 34 of the simulated bank with seed 1: 1,599,220 payments, 2,760 of them fraud |
| Tested on | days 42 to 55 of the same bank: 657,818 payments, 1,068 of them fraud |
| Files | [scorecard.json](../fraud_prevention_pipeline/models/scorecard.json), [model.json](../ml_and_experimentation/reports/model.json) with every number on this page |
| Made for | this demonstration. Its training used no real payment |

## Use

The scorecard sorts payments for people who review them. It blocks nothing by itself. An analyst sees the probability, the expected loss and the reasons, and decides.

Do not use its tables on real payments. They describe the habits of simulated people. The code that makes them can be trained on other data, if that data has cards, shops and devices.

## Results on the test days

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/candidates-dark.svg">
  <img alt="Precision and recall of three models, and their predicted against observed probabilities. The scorecard and the boosted trees overlap." src="images/charts/candidates-light.svg">
</picture>

| | Logistic regression | Boosted trees | Scorecard |
| --- | ---: | ---: | ---: |
| Average precision | 0.680 (0.637 to 0.719) | 0.803 (0.767 to 0.833) | 0.802 (0.769 to 0.834) |
| Alerts per day | 187 | 136 | 165 |
| Precision of the alerts | 28% | 43% | 36% |
| Recall of the alerts | 70% | 78% | 79% |
| Cost in euros | 42,684 | 31,911 | 32,325 |

The ranges hold 95% of 500 bootstrap samples, which draw whole cards because the payments of one attack resemble each other. The cost adds 5 euros per review to the amount and a fee of 25 euros for each fraud without an alert. With no alerts at all it would be 176,676 euros.

The trees cost 1.3% less. The streams use the scorecard all the same: it shows its reasons without a second model, and the service reads it without a machine learning library.

### By kind of fraud

| Scheme | Payments found | Attacks noticed | Euros stopped |
| --- | ---: | ---: | ---: |
| `card_testing` | 87% of 477 | 216 of 262 | 5,217 of 5,386 |
| `stolen_number` | 83% of 307 | 211 of 255 | 68,825 of 72,428 |
| `account_takeover` | 76% of 183 | 89 of 124 | 43,740 of 50,326 |
| `cloned_card` | 64% of 53 | 29 of 45 | 17,061 of 21,046 |
| `stolen_card` | 0% of 48 | 0 of 43 | 0 of 790 |

[How fraud is found](detection.md#what-they-miss) explains the zeros and shows a scheme that the training never saw.

### At other banks

A seed gives another bank with other people, shops and attacks. The same scorecard was tested on three of them without a new training.

| Bank | Average precision | Alerts per day | Cost saved |
| --- | ---: | ---: | ---: |
| 1, the one of the training | 0.802 | 165 | 82% |
| 2 | 0.800 | 163 | 78% |
| 3 | 0.815 | 162 | 79% |
| 4 | 0.787 | 166 | 80% |

## Labels

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/labels-dark.svg">
  <img alt="The bank knows 58% of the frauds after a day, 73% after a week and 82% after four weeks. Average precision is 0.792 with raw reports, 0.803 after a review and 0.809 with the truth." src="images/charts/labels-light.svg">
</picture>

A bank does not know the truth. It knows what its cardholders reported. On day 56, when the training starts, 485 of the 2,760 frauds of the training days have no report, and 68 genuine payments have one.

A review before the training repairs most of that. A first model looks for labels that seem out of place: 372 payments that look like fraud and have no report, and 228 reports about payments that look normal. Analysts settle these 600 cases with a call. The wrong labels fall from 553 to 210, and the average precision rises from 0.792 to 0.803. Training on the truth would give 0.809.

The first model scores each card after a training on the other cards only. A model repeats the wrong labels that it was trained on. The simulation plays the part of the cardholder and always answers correctly, which a real call does not.

The results on this page compare with the truth, which only a simulation has. The dashboard works with the reports, as a bank does. Its page Model health compares them with test results measured in the same way: a precision of 26% and a recall of 75%, one week after the payments.

## The first days of a stream

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/cold-start-dark.svg">
  <img alt="Alerts per day of a stream without history: a model trained on full profiles raises 1,400 on the first day, the scorecard 586. After a replay of 42 days the scorecard raises 164." src="images/charts/cold-start-light.svg">
</picture>

A stream that starts knows no card. Every device and every shop is new to it, as they are when a card is stolen. A model trained on full profiles takes the first day for a wave of fraud and raises 1,400 alerts.

The training therefore begins on day 0, when the profiles are empty. It learns from `history_days` how much a new device means for a card it hardly knows. That brings the first day down to 586 alerts. The rest is a matter of memory, so the stack replays six weeks of payments before the live ones. After a replay of one week, the following week would still have 226 alerts a day in place of 164.

## Monitoring

The page Model health of the dashboard shows three things:

- precision and recall of a week of payments against the reports, next to the values of the test
- the population stability index of each feature, against the training days with full profiles
- what other review costs would have done to the alerts of that week

## Limits

- The people are simulated, and so are their habits. [What it cannot tell you](simulation.md#what-it-cannot-tell-you) has the details.
- New cards get more false alerts: 0.98% of their genuine payments on the first day, 0.34% in the first week and 0.22% later.
- The model does not see which country or city a payment comes from. It sees how long the card knows the country, and that is enough to trouble travellers: 1.1% of their genuine payments in shops abroad raise an alert, against 0.03% of the payments in shops at home.
- Fraudsters react to a detector. Those of the simulation do not.

## Train it again

`make train` simulates the 56 days, reviews the labels, trains the three models and writes the scorecard, the report and the samples that the pipeline's tests replay. It takes 13 minutes on an Apple M4 Pro and gives the same files each time. If the features of the stream and those of the training differ in one digit, these tests fail.
