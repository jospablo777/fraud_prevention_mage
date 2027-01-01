# How fraud is found

Two detectors read the stream. A scorecard compares each payment with the past of its card, and a rule watches devices that pay with many cards. Both raise alerts that say why.

## One payment, step by step

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/payment-dark.svg">
  <img alt="A message with a payment of 866.03 euros arrives. The stream compares it with 46 earlier payments of the card. Nine red bars show what raises the probability of fraud, and a green one what lowers it. They add up to 99.9%, and the alert shows an expected loss of 890.40 euros." src="images/diagrams/payment-light.svg">
</picture>

Card 19999 belongs to someone in Spain. On 24 February its number pays online from Lisbon: 51.27 euros for digital goods, and three minutes later 866.03 euros at the same shop. The picture follows the second payment.

1. The message arrives in Kafka. Its key is the card, so all payments of a card come in order.
2. `card_features` loads the profile of the card, computes 17 features and saves the new profile.
3. `score_payments` looks up the points of each feature and adds them.
4. The expected loss is larger than the cost of a review, so `model_alerts` writes an alert with all the points and the three strongest reasons.
5. An analyst opens the alert. The dashboard [turns the points into percentage points](#from-points-to-percentage-points), as in the picture.

The payment before it, the one of 51.27 euros, had already raised an alert with a probability of 97%. You can follow both in [example.json](../ml_and_experimentation/reports/example.json).

## What the stream remembers

The stream keeps a profile of about 1 kB for each card: the payments of the last 24 hours, the shops, devices and countries with the time of their first use, and counts per category and time of day. The profile and the new payment give 17 features. Whitrow and others describe the aggregation of earlier payments as a strategy for this task [[1](#references)], and Bahnsen and others added the hours at which a card usually pays [[2](#references)].

| Group | Feature | What it tells |
| --- | --- | --- |
| The payment | `amount`, `channel`, `category` | how much, how the card was read, what the shop sells |
| The pace | `payments_1h`, `payments_24h`, `spent_24h` | whether somebody is in a hurry |
| | `minutes_since_last` | the time since the payment before |
| | `small_payments_1h`, `same_amount_1h` | payments up to 2.00, and repeated amounts, typical of tests |
| The habits | `times_usual_amount` | the amount over the card's typical one |
| | `category_share`, `hour_share` | how often the card buys this, at this time of day |
| | `history_days` | how long the stream knows the card |
| The relations | `shop_days`, `device_days`, `country_days` | how long the card knows the shop, the device and the country |
| | `travel_kmh` | the speed needed to get here from the last payment |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/feature-groups-dark.svg">
  <img alt="Average precision with one group of features after the other: 0.067, 0.248, 0.340 and 0.809." src="images/charts/feature-groups-light.svg">
</picture>

The chart adds one group after the other to the same model. The relations bring the largest step. Counting payments adds little, because 81% of the real attacks consist of a single payment.

### Ages say more than yes or no

`device_days` could be a simple question: has the card used this device before? The first fraudulent payment would answer no. The second one, three minutes later, would answer yes, because the fraudster's device is in the profile by then. An age keeps the difference. "Known for three minutes" gets almost as many points as "new".

Shops differ from devices. People try new ones every week, so the first payment in a shop gets 0.2 points. Another payment there within half an hour gets about 3.6.

Ages stop at 14 days. Without a limit they would grow past every value in the training, and the model would extrapolate.

## The scorecard

The model is a sum. Each feature has a table of points, eight pairs of features have one too, and the total gives the probability:

```
points      = base + f(amount) + f(channel) + … + f(amount, channel) + …
probability = 1 / (1 + exp(-points))
```

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/curves-dark.svg">
  <img alt="Points for the values of six features. A device known for less than an hour adds two points, one known for days takes up to three away." src="images/charts/curves-light.svg">
</picture>

The library [interpret](https://github.com/interpretml/interpret) fits these tables and calls the model an explainable boosting machine [[3](#references)]. Lou and others described how to choose the pairs [[4](#references)]. The training writes them to [scorecard.json](../fraud_prevention_pipeline/models/scorecard.json), a file of 246 kB. The service reads it with NumPy and needs no machine learning library. A channel or a kind of shop that was not in the training gets the points of a row for unknown names, so the payment is scored and the [monitoring](monitoring.md#the-data) hears of the new name.

The points are the explanation. Boosted trees need a second method, such as SHAP, to split a score among the features. Here the split is exact, because the score is the sum. A pair gives half of its points to each of its two features, so the points per feature still add up to the score.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/importance-dark.svg">
  <img alt="Mean size of the points of the ten strongest parts. Time with the device, the channel and the category lead." src="images/charts/importance-light.svg">
</picture>

### From points to percentage points

The points are log-odds, so one point multiplies the odds of fraud by 2.7. That is 1.7 percentage points for a payment at 1%, and 23 for one at 50%. Points say which reason is stronger, and little about the probability.

The pages therefore show percentage points. The number of a feature says by how much the probability rises when its points come in, as a mean over all orders in which the features could come. These numbers are called Shapley values [[5](#references), [6](#references)].

The payment in the picture starts from 0.002%, the probability of an average payment. The shop, known for three minutes, adds 20.7 percentage points, the country 19.9 and the device 12.7. The short time since the last payment takes 6.0 away. With the other features the sum is 99.9%.

Nothing here is an estimate. The probability of any set of features follows from the sum of their points, and [risk.py](../fraud_prevention_pipeline/risk.py) computes all 131,072 sets in 3 ms.

### Compared with boosted trees

Boosted trees rank the test payments with an average precision of 0.803, and the scorecard with 0.802. The [model card](model-card.md) has the full comparison. On the page How it decides of the dashboard you can look at every curve, change the values of a payment and see what each one does to the probability.

## From a probability to an alert

A review costs an analyst's time. A missed fraud costs its amount and a fee. An alert pays off when

```
probability × (amount + 25) > 5
```

with a fee of 25 euros per fraud and 5 euros per review. Both numbers are assumptions of this project. A payment of 2 euros raises an alert at a probability of 19%, and one of 500 euros at 1%. Elkan described such rules in 2001: "it can be rational not to approve a large credit card transaction even if the transaction is most likely legitimate" [[7](#references)].

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/review-cost-dark.svg">
  <img alt="Alerts per day and share of the stolen euros they stop, for review costs of 1 to 50 euros." src="images/charts/review-cost-light.svg">
</picture>

The pages show a probability below 5% in green, one below 50% in amber and a higher one in red. The color says how likely a fraud is, and the alert whether a review pays off. So 42% of the alerts are green, large payments with a small probability. On the test days 25 of these 980 were fraud. They saved 13,110 euros, and the 980 reviews cost 4,900.

Whoever leads the analysts can change the cost of a review in the dashboard while the stream runs. At 5 euros the scorecard raises 165 alerts a day and stops 90% of the stolen euros. At 20 euros it raises 78 and stops 84%.

## The rule for devices

A bot that tests stolen numbers [[8](#references)] uses each card once. The scorecard judges one card at a time, so it sees one small payment. These payments share the bot's computer. So the stream `detect_card_testing` reads the payments again with the device as their key. When a device has paid with four cards within an hour, all of its payments in that hour become alerts, the first three included.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/card-testing-dark.svg">
  <img alt="Precision and recall of the rule for limits of 2 to 10 cards. At 4 cards the precision is 79% and the recall 65%." src="images/charts/card-testing-light.svg">
</picture>

Couples share a tablet, and phones with factory settings look alike. With a limit of two cards the rule would raise 2,293 alerts in the two test weeks, 14% of them right. With four it raises 394, 79% of them right, and finds 28 of the 33 bots that show their device. Other bots hide it, and the rule cannot see them. Three in ten payments that test a card come from those. So the rule finds 65% of all such payments, and 93% of the ones with a device.

## What they miss

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/schemes-dark.svg">
  <img alt="Share of euros and payments found per scheme: card testing 97% and 87%, stolen number 95% and 83%, account takeover 87% and 76%, cloned card 81% and 64%, stolen card 0%, remote access 42% and 26%." src="images/charts/schemes-light.svg">
</picture>

A lost card that pays a few euros nearby looks like its owner. The scorecard finds none of these payments. All 48 of them took 790 euros in two weeks, about 16 euros each, and a review costs 5.

The scheme `remote_access` pays from the cardholder's own phone, and no training day contains it. The scorecard finds a quarter of these payments, mostly the large ones. Start this incident on the page Changes of Model watch, and see how many of its payments get an alert.

A new card has no habits. On its first day, 0.98% of the genuine payments raise an alert. For cards known for more than a week the share is 0.22%.

## References

1. C. Whitrow, D. J. Hand, P. Juszczak, D. Weston, N. M. Adams, ["Transaction aggregation as a strategy for credit card fraud detection"](https://doi.org/10.1007/s10618-008-0116-z), Data Mining and Knowledge Discovery 18(1), 2009.
2. A. C. Bahnsen, D. Aouada, A. Stojanovic, B. Ottersten, ["Feature engineering strategies for credit card fraud detection"](https://doi.org/10.1016/j.eswa.2015.12.030), Expert Systems with Applications 51, 2016.
3. H. Nori, S. Jenkins, P. Koch, R. Caruana, ["InterpretML: A Unified Framework for Machine Learning Interpretability"](https://arxiv.org/abs/1909.09223), 2019.
4. Y. Lou, R. Caruana, J. Gehrke, G. Hooker, ["Accurate Intelligible Models with Pairwise Interactions"](https://doi.org/10.1145/2487575.2487579), KDD 2013.
5. L. S. Shapley, ["A Value for N-Person Games"](https://doi.org/10.7249/P0295), RAND, 1952.
6. S. M. Lundberg, S.-I. Lee, ["A Unified Approach to Interpreting Model Predictions"](https://arxiv.org/abs/1705.07874), 2017.
7. C. Elkan, ["The Foundations of Cost-Sensitive Learning"](https://cseweb.ucsd.edu/~elkan/rescale.pdf), IJCAI, 2001.
8. Stripe, ["Protect yourself from card testing"](https://docs.stripe.com/disputes/prevention/card-testing).
