# Model card: fraud scorecard 2.0.0

| | |
| --- | --- |
| Gives | the probability that a card payment is fraud |
| Kind of model | a sum of 17 curves and 8 tables of pairs, known as an explainable boosting machine [[1](#references)], [[2](#references)] |
| Trained on | days 0 to 34 of the simulated bank with seed 1: 1,599,220 payments, 2,760 of them fraud |
| Tested on | days 42 to 55 of the same bank: 657,818 payments, 1,068 of them fraud |
| Files | [scorecard.json](../fraud_prevention_pipeline/models/scorecard.json), [model.json](../ml_and_experimentation/reports/model.json) with the results on the test days, [study.json](../ml_and_experimentation/reports/study.json) with those at other banks and of the first days, [monitoring.json](../benchmarks/results/monitoring.json) with those of a bank that changes |
| Made for | this demonstration. Its training used no real payment |

Mitchell and others proposed such pages [[3](#references)]. They say what a model is meant for, how it was tested, and how well it does for separate groups.

## Use

The scorecard sorts payments for people who review them. It blocks nothing by itself. An analyst sees the probability, the expected loss and the reasons, and decides. [Work a case](tutorials/work-a-case.md) shows how.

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

Precision is the share of the alerts that are fraud, and recall the share of the fraud that has an alert. A lower limit for alerts raises recall and costs precision. Average precision sums up both over all limits, which says more than an ROC curve when one payment in 600 is fraud [[5](#references)].

The boosted trees are CatBoost's [[4](#references)]. The ranges hold 95% of 500 bootstrap samples, which draw whole cards because the payments of one attack resemble each other [[6](#references)]. The cost adds 5 euros per review to the amount and a fee of 25 euros for each fraud without an alert. Bahnsen and others proposed such a measure [[7](#references)]. With no alerts at all it would be 176,676 euros.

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

### By level of risk

The pages show a probability in one of three colors.

| Level | Probability | Payments | Fraud among them | Alerts | Right | Euros saved | Cost of the reviews |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Low, green | below 5% | 656,179 | 208, or 1 in 3,155 | 980 | 25 | 13,110 | 4,900 |
| Medium, amber | 5% to 50% | 962 | 216, or 22% | 651 | 173 | 38,537 | 3,255 |
| High, red | from 50% | 677 | 644, or 95% | 677 | 644 | 104,245 | 3,385 |

[Alerts follow the expected loss](detection.md#from-a-probability-to-an-alert), so a large amount raises one at a low probability as well. Few of these alerts are right, and they still save more than they cost. The euros saved are the amounts of the frauds with an alert, and the fee of 25 euros for each.

### At other banks

A seed gives another bank with other people, shops and attacks. The same scorecard was tested on three of them without a new training.

| Bank | Average precision | Alerts per day | Cost saved |
| --- | ---: | ---: | ---: |
| 1, the one of the training | 0.802 | 165 | 82% |
| 2 | 0.800 | 163 | 78% |
| 3 | 0.815 | 162 | 79% |
| 4 | 0.787 | 166 | 80% |

### The opinions beside it

The [Case desk](interpretation.md#second-opinions) shows two more opinions about each alert. Neither of them raises one.

| | Average precision on the test days |
| --- | ---: |
| The scorecard | 0.802 (0.769 to 0.834) |
| Its eight versions, one by one | 0.796 to 0.801 |
| The second model | 0.807 (0.775 to 0.837) |

The second model is made of boosted trees like the candidate above, with one setting changed so that its reasons are easier to read. [CatBoost's tools](catboost.md) looks inside it, and [checks.json](../fraud_prevention_pipeline/models/checks.json) has its results.

## Labels

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/labels-dark.svg">
  <img alt="The bank knows 58% of the frauds after a day, 73% after a week and 82% after four weeks. The average precision of boosted trees is 0.792 after a training on raw reports, 0.803 on reviewed ones and 0.809 on the truth." src="images/charts/labels-light.svg">
</picture>

A bank does not know the truth. It knows what its cardholders reported. On day 56, when the training starts, 485 of the 2,760 frauds of the training days have no report, and 68 genuine payments have one.

A review before the training repairs most of that. A first model looks for labels that seem out of place: 372 payments that look like fraud and have no report, and 228 reports about payments that look normal. Analysts settle these 600 cases with a call. The wrong labels fall from 553 to 210. The average precision of the boosted trees rises from 0.792 to 0.803, and a training on the truth would give 0.809.

The first model scores each card after a training on the other cards only. A model repeats the wrong labels that it was trained on. The method is that of Northcutt and others [[8](#references)], with two fixed limits in place of theirs. The simulation plays the part of the cardholder and always answers correctly, which a real call does not.

The results on this page compare with the truth, which only a simulation has. The dashboard works with the reports, as a bank does. Its page Model health compares them with test results measured in the same way: a precision of 26% and a recall of 75%, one week after the payments.

## The first days of a stream

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/cold-start-dark.svg">
  <img alt="Alerts per day of a stream without history: boosted trees trained on full profiles raise 1,400 on the first day, the scorecard 586. After a replay of 42 days the scorecard raises 164." src="images/charts/cold-start-light.svg">
</picture>

A stream that starts knows no card. Every device and every shop is new to it, as they are when a card is stolen. Boosted trees that were trained on full profiles take the first day for a wave of fraud and raise 1,400 alerts.

The training therefore begins on day 0, when the profiles are empty. The model learns from `history_days` how much a new device means for a card it hardly knows. The boosted trees then raise 683 alerts on the first day, and the scorecard 586. The rest is a matter of memory, so the stack replays six weeks of payments before the live ones. After a replay of one week, the following week would still have 226 alerts a day in place of 164.

## When the world changes

The scorecard was trained on five calm weeks. [The monitoring study](monitoring.md#how-well-it-works) also measured what becomes of it when the bank changes. The numbers are medians of six banks that no training has seen, over the first 14 days of each change.

| Change | Fraud found | Alerts that are right | Alerts a day | Missed a day |
| --- | ---: | ---: | ---: | ---: |
| None | 79% | 38% | 164 | €1,245 |
| Half of the visits to shops become online payments | 79% | 26% | 235 | €1,274 |
| Every purchase costs 40% more | 79% | 31% | 201 | €1,208 |
| Three times as many cardholders travel | 80% | 29% | 212 | €1,240 |
| 30% more cards, with an unknown past | 77% | 31% | 250 | €1,652 |
| Thieves copy a habit of the victim with a chance of 95% in place of 35% | 42% | 24% | 136 | €5,448 |
| 70% of the attacks that do not come from bots go through the victim's own phone | 61% | 32% | 150 | €4,359 |
| 3% of the cardholders buy game credits in quick, equal payments | 79% | 4% | 1,420 | €1,208 |
| Three times as many attacks | 79% | 64% | 293 | €3,435 |
| 80% of the online shops send no device | 75% | 10% | 560 | €1,304 |
| 10% of the shops send cents in place of euros | 81% | 9% | 677 | €2,048 |

Prices, travel and a wave of fraud leave the share of found fraud as it is. The scorecard misses far more if thieves copy their victims or use the victim's phone. In three other cases about nine of ten alerts are false, or more: quick purchases in a game, missing devices and amounts in cents. Broken data needs a repair. New fraud and new habits need a rule, and later a new training.

## Monitoring

The test days of the scorecard, 42 to 55, are the reference for its [monitoring](monitoring.md). Every later day is compared with them: the data, the 17 features, the scores and the reports of fraud. The verdicts are on the pages of Model watch.

The page Model health of the dashboard shows the latest verdict, and next to it

- precision and recall of a week of payments against the reports, with the values of the test
- what other review costs would have done to the alerts of that week

## Limits

- The people are simulated, and so are their habits. [What it cannot tell you](simulation.md#what-it-cannot-tell-you) has the details.
- New cards get more false alerts: 0.98% of their genuine payments on the first day, 0.34% in the first week and 0.22% later.
- The model does not see which country or city a payment comes from. It sees how long the card knows the country, and that is enough to trouble travelers: 1.1% of their genuine payments in shops abroad raise an alert, against 0.03% of the payments in shops at home.
- It knows the fraud of its training days. Real fraudsters react to a detector, and the scorecard finds [about half as much](#when-the-world-changes) once they copy their victims.

## Train it again

`make train` simulates the 56 days, reviews the labels, trains the models and writes the scorecard with its versions, the second model, their reports and the samples that the pipeline's tests replay. It takes 13 minutes on an Apple M4 Pro and gives the same files each time. If the features of the stream and those of the training differ in one digit, these tests fail.

## References

1. H. Nori, S. Jenkins, P. Koch, R. Caruana, ["InterpretML: A Unified Framework for Machine Learning Interpretability"](https://arxiv.org/abs/1909.09223), 2019.
2. Y. Lou, R. Caruana, J. Gehrke, G. Hooker, ["Accurate Intelligible Models with Pairwise Interactions"](https://doi.org/10.1145/2487575.2487579), KDD 2013.
3. M. Mitchell and others, ["Model Cards for Model Reporting"](https://doi.org/10.1145/3287560.3287596), Conference on Fairness, Accountability, and Transparency, 2019.
4. L. Prokhorenkova, G. Gusev, A. Vorobev, A. V. Dorogush, A. Gulin, ["CatBoost: unbiased boosting with categorical features"](https://arxiv.org/abs/1706.09516), 2018.
5. T. Saito, M. Rehmsmeier, ["The Precision-Recall Plot Is More Informative than the ROC Plot When Evaluating Binary Classifiers on Imbalanced Datasets"](https://doi.org/10.1371/journal.pone.0118432), PLOS ONE 10(3), 2015.
6. C. A. Field, A. H. Welsh, ["Bootstrapping clustered data"](https://doi.org/10.1111/j.1467-9868.2007.00593.x), Journal of the Royal Statistical Society B 69(3), 2007.
7. A. C. Bahnsen, A. Stojanovic, D. Aouada, B. Ottersten, ["Cost Sensitive Credit Card Fraud Detection Using Bayes Minimum Risk"](https://doi.org/10.1109/ICMLA.2013.68), ICMLA, 2013.
8. C. G. Northcutt, L. Jiang, I. L. Chuang, ["Confident Learning: Estimating Uncertainty in Dataset Labels"](https://arxiv.org/abs/1911.00068), Journal of Artificial Intelligence Research 70, 2021.
