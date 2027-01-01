# The simulated bank

The bank has 20,000 cards, 3,076 shops in 38 cities and about 46,000 payments a day. Some 78 of those payments are fraud. This page separates the measured parts from the assumed ones and follows the simulator through a day.

## Why simulate a bank

A well-known public collection of card payments comes from the [Machine Learning Group of the ULB](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud) in Brussels [[1](#references)]. It has 284,807 payments made on two days of September 2013, and 492 of them are fraud. To protect the cardholders, its authors turned the original columns into 28 principal components, `V1` to `V28`. Only the time, the amount and the label kept their meaning. There is no card number, so nobody can check whether a payment fits the ones before it.

Version 1 of this project trained a synthesizer on those columns and streamed the rows it made. An analyst who reads "`V14` is -6.6" learns nothing from it. The generated fraud was also of little use: version 1's model gives 97.7% of the 473 real frauds a probability above 0.2, and 0.26% of the generated ones.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/original-generator-dark.svg">
  <img alt="Distribution of the feature V14. The generated fraud lies on top of the genuine payments, far from the real fraud." src="images/charts/original-generator-light.svg">
</picture>

Version 2 simulates the people. Cardholders have a home, a budget and habits. Shops have a place and a price level, and fraudsters follow a scheme. Every column has a name, and you can look up in the code why a payment has the values it has.

## What is measured and what is assumed

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/simulator-dark.svg">
  <img alt="Hours, amounts, bursts and attacks are measured on real payments. People, shops, devices, schemes and reports are assumed. Both make one day, which goes to the live stream and to the training." src="images/diagrams/simulator-light.svg">
</picture>

`make calibrate` measures five things on the real payments, after dropping 1,081 rows that repeat another one:

| Measured | Where the simulator uses it |
| --- | --- |
| 0.167% of the payments are fraud | the number of attacks per day |
| payments per quarter of an hour, for cardholders and for fraudsters | the hours of purchases and of attacks |
| the payment rate drifts by 18% around its trend, and forgets a drift within 40 seconds | bursts, different ones every day. They follow the Ornstein-Uhlenbeck process [[2](#references)] |
| 10,001 quantiles of the genuine amounts | the amounts of purchases |
| 306 attacks, each with the seconds and the amounts of its payments | every simulated attack replays one |

The data set does not mark attacks, so `calibration.py` finds them. Two frauds belong to one attack if they are less than 30 minutes apart and closer to each other than 99% of random pairs, over all features. The 473 frauds form 306 groups. With shuffled times they form 441, so chance explains about a fifth of the links.

The data set says nothing about cities, shops, trips, devices, schemes of fraud, or how long a victim waits before calling the bank. Those numbers are assumptions. You find them as constants at the top of [world.py](../data_synthesizer/src/data_synthesizer/world.py), [purchases.py](../data_synthesizer/src/data_synthesizer/purchases.py), [attacks.py](../data_synthesizer/src/data_synthesizer/attacks.py) and [reports.py](../data_synthesizer/src/data_synthesizer/reports.py). Change one, run `make train`, and see what it does to the model.

## One day

### Purchases

Cardholders go out, or online, a few times a day around their usual hours. On each occasion they pay one to four times, minutes apart. About seven in ten of those payments go to a shop they know.

Many genuine payments look odd, and the simulation keeps them in. Some cardholders travel. Couples share a tablet. One in twenty uses a private network that shows another city for half of their online payments, and popular phones with factory settings share one identity.

The amount comes last. Each payment has a level: the sum of its category, its cardholder, its shop and some noise. The rank of that level among all payments picks the real amount with the same rank. Electronics cost more than bus tickets, and together the amounts keep the measured distribution, prices such as 9.99 included.

### Attacks

An attack takes its gaps and its amounts from one of the 306 real ones, with some noise. A scheme adds the place, the device and the shop:

| Scheme | What happens | Share of attacks |
| --- | --- | ---: |
| `card_testing` | A bot tries stolen card numbers with tiny payments, all from one computer | 39% |
| `stolen_number` | Someone shops online with a stolen number | 31% |
| `account_takeover` | Someone pays from the cardholder's account, at a shop the card knows | 18% |
| `stolen_card` | A lost card pays in shops nearby, below the limit that asks for a PIN | 6% |
| `cloned_card` | A copy of the magnetic stripe pays in another city | 6% |
| `remote_access` | A fraudster controls the victim's own phone | 0%, only in incidents |

The yearly report of UK Finance has figures on most of these kinds: purchases with a stolen number, account takeovers, lost and stolen cards, and copies of the magnetic stripe [[3](#references)]. Stripe describes the tests: "Card testers create small amount payments, which cardholders are less likely to notice and report as fraudulent." [[4](#references)] In the European Union a bank may accept a contactless payment of up to 50 euros without a PIN [[5](#references)]. The shares in the table are assumptions.

### Reports

A bank learns about fraud from its customers, and it waits for them. Research calls this wait verification latency [[6](#references)]. Here five in six attacks are reported. Of the reported frauds, 70% are known within a day, 88% within a week, and the last ones after 45 days. One genuine payment in 20,000 is reported by mistake. The scorecard trains on these reports, so they limit how good its labels can be. The [model card](model-card.md#labels) measures by how much.

## Compared with real payments

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/realism-dark.svg">
  <img alt="Hours of payments, hours of fraud, amounts and payments per attack, real and simulated. The lines lie on each other." src="images/charts/realism-light.svg">
</picture>

| | Real | Simulated |
| --- | ---: | ---: |
| Median and 95th percentile of genuine amounts | 22.00 and 365 | 22.00 and 365 |
| Median and 95th percentile of fraudulent amounts | 9.82 and 656 | 11.28 and 658 |
| Attacks with a single payment | 81.4% | 81.0% |
| Frauds of exactly 1.00 | 22.2% | 21.5% |
| Drift of the payment rate, and seconds until it is forgotten | 18.4%, 40.5 | 18.5%, 36.2 |

The simulated column holds the mean of three banks. The hours of payments correlate at 0.999 and the hours of fraud at 0.955. `make calibrate` repeats this comparison.

## How hard the fraud is to find

A simulator can make fraud as obvious or as hidden as its author wants. Here one number decides. `imitation` is the chance that a fraudster copies a habit of the victim: the city, the device, the shop or the hour. Professional fraudsters do so, "to approximate legal forms and to counter detection systems" [[7](#references)].

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/difficulty-dark.svg">
  <img alt="Average precision falls from 0.94 to 0.57 as fraudsters imitate more. At 0.35 it is 0.81, close to the 0.80 on real payments." src="images/charts/difficulty-light.svg">
</picture>

The value 0.35 comes from an experiment. Boosted trees with one recipe were trained on the real payments and on simulated ones. They reach an average precision of 0.798 on the real test hours, and 0.810 on simulated days at 0.35 (mean of four banks). At 0.2 the same trees reach 0.868, and at 0.5 they reach 0.749.

## The same bank everywhere

A day depends on the seed, on its number, and on the incidents and changes that somebody started. Each purpose and each day has a random generator of its own ([chance.py](../data_synthesizer/src/data_synthesizer/chance.py)), so you can compute any day alone. What would need a large table, such as the favorite shops of every card, is hashed with the last step of SplitMix64 [[8](#references)]. Three parts of the project depend on that:

- The training reads the payments that the stream will carry, without Kafka.
- The simulator can stop anywhere and go on without a gap or a repeated payment.
- `make check` computes what the stores must hold, and compares every row.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/timeline-dark.svg">
  <img alt="Days 0 to 34 are for training, 35 to 41 for validation, 42 to 55 for the test. Live payments start on day 56. The stack replays days 14 to 55 when it starts." src="images/diagrams/timeline-light.svg">
</picture>

Sixty days hold 2.8 million payments. The simulator computes them in 1.2 seconds on an Apple M4 Pro.

## Incidents

An incident is over within hours. The page Changes of Model watch (http://127.0.0.1:8502/changes) starts one while you watch. So does the API, for example with `curl -X POST http://127.0.0.1:8000/incidents -H 'Content-Type: application/json' -d '{"kind": "number_leak"}'`.

| Incident | What happens | Where you see it |
| --- | --- | --- |
| `testing_campaign` | Bots try 40 stolen numbers within two hours | alerts of the rule for devices |
| `number_leak` | Thieves use 40 stolen numbers for larger purchases | alerts of the scorecard |
| `remote_access` | A scheme that no training day contains | few alerts: the scorecard finds 26% of these payments |
| `malformed` | A producer sends 40 broken messages | the topic `refused-payments`, each with a reason |

## Changes that last

A change lasts for days, or until somebody ends it: prices rise, shopping moves to the internet, fraudsters learn, a shop forgets a field. There are twelve of them, each with a strength, a shape and a first day. [The monitoring lab](monitoring-lab.md) describes them, and shows how to start one on a page or from a file.

For the simulation a change is a number between 0 and 1 for each day ([changes.py](../data_synthesizer/src/data_synthesizer/changes.py)). The code that makes purchases, attacks, messages and reports reads it. At 0 the day is the one of the calm bank, bit by bit, and customers who have joined the bank stay there. So everything above stays true until somebody starts a change, and `make check` can compute a changed bank as well.

## What it cannot tell you

Results on simulated payments describe the simulation. They show how the system behaves and how its parts compare. They do not say how much fraud this scorecard would find at a real bank.

The people are simple, too. Nobody changes jobs or moves to another city, and no shop closes. Fraudsters change their ways if you [tell them to](monitoring-lab.md#concept-drift-the-same-payment-means-something-else). They never do it because a payment was stopped.

## References

1. A. Dal Pozzolo, O. Caelen, R. A. Johnson, G. Bontempi, ["Calibrating Probability with Undersampling for Unbalanced Classification"](https://doi.org/10.1109/SSCI.2015.33), IEEE Symposium Series on Computational Intelligence, 2015. The data are on [Kaggle](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud).
2. G. E. Uhlenbeck, L. S. Ornstein, ["On the Theory of the Brownian Motion"](https://doi.org/10.1103/PhysRev.36.823), Physical Review 36(5), 1930.
3. UK Finance, ["Annual Fraud Report 2026"](https://www.ukfinance.org.uk/system/files/2026-06/UK%20Finance%20Fraud%20Report%202026.pdf), pages 23 to 26.
4. Stripe, ["Protect yourself from card testing"](https://docs.stripe.com/disputes/prevention/card-testing).
5. [Commission Delegated Regulation (EU) 2018/389](https://eur-lex.europa.eu/eli/reg_del/2018/389/oj), article 11.
6. A. Dal Pozzolo, G. Boracchi, O. Caelen, C. Alippi, G. Bontempi, ["Credit Card Fraud Detection: A Realistic Modeling and a Novel Learning Strategy"](https://doi.org/10.1109/TNNLS.2017.2736643), IEEE Transactions on Neural Networks and Learning Systems 29(8), 2018.
7. C. Phua, V. Lee, K. Smith, R. Gayler, ["A Comprehensive Survey of Data Mining-based Fraud Detection Research"](https://arxiv.org/abs/1009.6119), 2010.
8. G. L. Steele, D. Lea, C. H. Flood, ["Fast splittable pseudorandom number generators"](https://doi.org/10.1145/2660193.2660195), OOPSLA, 2014. The constants are those of S. Vigna's [splitmix64.c](https://prng.di.unimi.it/splitmix64.c).
