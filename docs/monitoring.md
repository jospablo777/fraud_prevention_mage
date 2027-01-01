# Monitoring the scorecard

A scorecard learns from old payments and then meets new ones for months. The monitoring compares every day with the days on which the scorecard was tested. It says in one sentence whether something is wrong, names the cause, and shows the measurements behind it.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/screenshots/watch-overview-dark.png">
  <img alt="The overview of Model watch on a day with a problem. A sentence says that the scorecard finds far less of the reported fraud than usual. Below it four questions with their answers, and a grid with every day." src="images/screenshots/watch-overview-light.png">
</picture>

In the picture the fraudsters have learned to copy the habits of their victims. No input moved, and the number of alerts stayed within its limits: 105, where 176 are usual. Only the reports of the cardholders tell that the thefts go unseen.

`make up` starts the pages at http://127.0.0.1:8502. [The monitoring lab](monitoring-lab.md) shows how to cause such a problem yourself, and [Decisions](decisions.md) has the reasons for the design.

## What can go wrong

Research separates the changes that a model can meet [[1](#references), [2](#references), [3](#references)]. The difference matters, because each one needs another answer:

| Name | What happens | Example | What helps |
| --- | --- | --- | --- |
| Data drift | Payments look different. Two that look the same are fraud as often as before | Prices rise by 40% | Nothing, as long as the scorecard finds its share |
| Concept drift | Payments that look the same are fraud more or less often than before | Fraudsters pay from the victim's own phone | A rule today, a new training soon |
| Label shift | There is more fraud, of the known kinds | Three times as many attacks | More analysts |
| Broken data | The payments are as before, and their messages are wrong | A payment page forgets to send the device | Repair the source |
| Trouble with labels | The fraud is as before, and the bank hears of it late or never | Reports get lost on their way | Repair the reports, and train on no day without them |

A monitor that only says "drift" leaves the choice to its reader. Whoever trains a new scorecard on the days with lost reports teaches it that fraud is rare.

Supervisors of banks ask for both views. The guidance of the American agencies on model risk of April 2026 describes monitoring as "an evaluation of the extent to which a model is performing as expected given potential changes in products, exposures, activities, clients, data relevance, or market conditions". Its second part, outcomes analysis, "compares model outputs to corresponding real-world outcomes" [[4](#references)]. Here the first is the work of the questions about data, inputs and score, and the second that of the reports.

## Four questions

A broken field changes the inputs, the inputs change the scores, and the scores decide which fraud is found. The monitoring asks in this order:

| Question | What is measured | Too much is |
| --- | --- | --- |
| Is the data whole? | payments of the day | less than 70% of the usual number |
| | payments that arrived twice, channels or kinds of shops nobody knows | a single one |
| | amounts above the 99.9% quantile | ten times the usual share |
| | online payments without the device | 1.5 times the usual share |
| | shops that stopped sending the device, shops with amounts 30 times as high as before | more than two shops |
| Do payments look as before? | the shift of each of the 17 features, from 0 to 1 | 0.04, or more for small banks and restless features |
| Does it score as before? | alerts per payment | twice the usual share, or less than 0.4 times |
| | the cost of a review, which sets the limit for alerts | any other one |
| | the distribution of the scores | as for the features |
| Does it still find the fraud? | cards with reported fraud, against the usual number so soon after the payment | 3.5 standard deviations |
| | the share of these cards that had an alert | 3.5 standard deviations below the usual share |

Two more measurements explain and raise no finding: the points that each feature gives, and the performance that the scores themselves promise.

Each question has one of four answers. Everything is as usual, or something changed without harm so far, or somebody has to act. The fourth is an arrow: a limit was passed as a consequence of another finding.

## What is known when

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/clocks-dark.svg">
  <img alt="A payment and its score are known at once. The hourly watch notices a broken field or a flood of alerts after 4 to 7 hours. The verdict on a day follows when it is over. Of the fraud, 41% is reported after six hours, 58% after a day, 73% after a week and 82% after four weeks." src="images/diagrams/clocks-light.svg">
</picture>

The label of a payment comes late. A cardholder has to notice the theft and call. Dal Pozzolo and others name this delay, next to concept drift and the rarity of fraud, among the problems that make detection hard in practice [[5](#references)]. Three clocks follow from it:

1. A field that breaks or a flood of alerts shows in the payments alone, within hours. `watch_hours` reads six signals: payments, their typical amount, the share of online payments, the share without a device, the typical score, and alerts.
2. A whole day has all hours and all kinds of customers, so its distributions can be compared. `judge_days` gives the verdict one hour after its end.
3. Reports of fraud need days or weeks. The monitoring does not wait for the last one. It compares with the number that is usually known so early.

## How a day is judged

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/monitoring-dark.svg">
  <img alt="The pipeline judge_days reads the payments of a day and the reports, runs six measuring blocks against the reference, names the main cause, stores the verdict and tells people. Three more pipelines set the reference, watch the hours and make a report on request." src="images/diagrams/monitoring-light.svg">
</picture>

Each box is a file in [fraud_prevention_pipeline](../fraud_prevention_pipeline). [Components](components.md#the-monitoring-service) describes the service around them.

### The reference

`set_reference` runs once for each version of the scorecard. It takes the days on which the scorecard was tested (days 42 to 55), because its release rested on the results of these days. It fits the monitors, notes the usual values of the bank and of each shop, and keeps a sample of 20,000 payments on a volume of its own. A stream that starts empty needs three weeks to know its cards. Until then the features move from day to day, by up to 0.5 in the second week, 0.15 in the third and less than 0.02 after it. Such days are no reference. If a stack starts with less than four weeks of history, the first seven days after these three weeks take the place of the test days.

The reference also needs 50 payments that were reported as fraud, because nobody can say what is usual from fewer. A bank with 5,000 cards has enough of them as a rule. With less, the monitoring waits and says so on its pages.

A release brings a new reference. The older payments in the lake still have the scores of the scorecard before, so the queries of the monitoring score them again ([stores.py](../fraud_prevention_pipeline/stores.py)). Every comparison is then between scores of one scorecard, and a release raises no alarm of its own.

A reference gets old. In a bank that ran for five simulated months, the first finding came twelve weeks after the test. The share of the time of day had passed its limit of 4%, because every card had a longer past by then and its usual hours were known better. From then on every other day had this note, with 5% at most. The scorecard found as much of the fraud as before, 74% to 78% in each month. [Operations](operations.md#housekeeping-of-the-monitoring) tells how to set a new reference.

### The data

[check_data.py](../fraud_prevention_pipeline/transformers/check_data.py) lets Evidently count the payments, the unknown names, the extreme amounts and the missing devices, each with a test. One payment with an unknown name is enough for an alarm: the stream gives it the points for unknown names, which are a guess. Two questions need the shops one by one, and SQL answers them. A share of missing devices that rises from 8% to 76% says that something broke. The 465 shops that used to send the device, and leave it out now, say where.

### The inputs

[compare_inputs.py](../fraud_prevention_pipeline/transformers/compare_inputs.py) uses NannyML. For a number it takes the Kolmogorov-Smirnov statistic, the largest distance between two cumulative distributions. For a name it takes the L-infinity distance, the largest change of one share. Both have the same meaning: at least this part of the payments moved to other values. NannyML leaves missing values out, so their share is compared as well.

A feature that moved counts only as a *watch*. Among 17 features one moves often, and most moves are harmless. [Drift alone raises no alarm](decisions.md#drift-alone-raises-no-alarm) has the measurements and the sources behind this rule.

### The score

The scorecard is a sum of points, so a change of its scores splits exactly. [explain_scores.py](../fraud_prevention_pipeline/transformers/explain_scores.py) computes the mean points of each feature and compares them with the reference. If the alerts triple, the page shows which features gave the additional points. The distribution of the scores is compared like a feature. Rabanser and others tried many ways to detect a shift in the data, and tests on the outputs of a trained classifier did best overall [[6](#references)].

### The fraud

There are two ways to know how much fraud the scorecard finds, one early and one certain.

The early one reads the scores. Of ten payments with a score of 0.3, three should be fraud. NannyML's confidence-based performance estimation adds up these promises. It gives the share of the fraud with an alert (the recall) and the share of right alerts (the precision) without a single report [[7](#references), [8](#references)]. Its guide names the conditions, among them: "The monitored model returns well-calibrated probabilities." and "There is no concept drift." [[8](#references)] So the estimate stands next to the reports and never raises a finding.

The certain one counts reports. [count_reports.py](../fraud_prevention_pipeline/transformers/count_reports.py) takes the cards with reported fraud on the last 1, 2, 3, 5 and 7 days, and compares them with what the bank usually knows that early. With T cards, of which C had an alert, a usual number E, a usual share p, and n cards of the reference behind both:

```
more or less fraud     z = (T / E − 1) / √(1/E + 1/n)
found or missed        z = (C / T − p) / √(p·(1 − p)·(1/T + 1/n))
```

The first one treats thefts as rare independent events, whose number varies by its square root. The second one is the test for the shares of two samples. A value beyond 3.5 counts. In [the study](#how-well-it-works) this happened on 1 of 336 calm days.

[explain_fraud.py](../fraud_prevention_pipeline/transformers/explain_fraud.py) looks at the points of the stolen cards. If the thieves now pay from the victim's phone, the feature "days with the device" stops giving points to thefts. The page names it, and shows the largest missed payments with what raised and what lowered their score.

### One sentence

[diagnose.py](../fraud_prevention_pipeline/transformers/diagnose.py) turns some 80 measurements into findings. It asks for broken data first, then for missing reports, then for missed or additional fraud, then for alerts, and last for inputs. Broken data ends the search, because everything after it follows from it. [The lab](monitoring-lab.md#tell-the-causes-apart) has this order as a picture.

A finding has a title, an explanation with its numbers, a piece of advice, and its first day. `tell_people` writes one notice for each new alarm. With `ALERT_WEBHOOK_URL` in `.env` it also goes to a chat, as `{"text": "..."}`. A problem that lasts for weeks is told once.

## From hour to hour

The verdict on a day comes too late for a field that broke at noon. `watch_hours` compares each hour with the same hour of the reference days, which takes the rhythm of the day out. A count of alerts varies more the larger it is. Its square root varies equally at every level [[9](#references)], so the watch compares that. Then three methods share the work [[10](#references), [11](#references), [12](#references)]:

1. ADWIN from the library River keeps a window of the latest hours. It drops the older part as soon as its mean differs from that of the newer part.
2. ruptures looks back over the window and finds the hour at which the mean changed.
3. Page's test finds the end of the change. It adds up, hour by hour, how much better the usual level explains the signal than the changed one.

A message follows if the change is large enough to matter to a person, such as 3 more payments in 100 without a device. It says what changed and since when. A second one tells that the signal is back at its usual level, as a rule three hours after the end.

In this example from the study, 40% of the payments stay away for a day:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/hourly-watch-dark.svg">
  <img alt="Payments per hour over three days, in blue, on the usual number for each hour, in gray. From Monday 10:00 to Tuesday 10:00 they are 40% below it. The first message comes at 14:00, the second one at 13:00 on the next day. A second chart shows the evidence for the usual level: zero during the fault, then 21, 31 and 57 in the three hours after it, where 25 is enough." src="images/charts/hourly-watch-light.svg">
</picture>

At night the payments fall every day, and the gray line falls with them, so a night raises no message. The evidence for the usual level adds up as soon as the payments are back. It is enough in the second hour, and the message waits for a third one.

Each run counts the payments in every hour of the Delta table, and measures an hour again if it has more of them than before. After a pause some payments reach the table later than others. They were 18 hours apart in a test with a pause of 30 days, and an hour with half of its payments looks like a change. A message goes out only when a second run has found the same change with the same numbers.

## How well it works

`make bench-monitor` answers with an experiment. The limits were chosen on four simulated banks. Twelve others, with other people, shops and attacks, go through six calm weeks, of which the first two are the reference. Then each of the twelve changes begins at six of these banks, suddenly at full, half and a quarter of its strength, or growing for 14 days. The calm goes on at all twelve for comparison. The blocks of the service judge every day with what was known at its end. The results are in [monitoring.json](../benchmarks/results/monitoring.json).

The 336 calm days after the reference brought one finding, and it lasted a day. The hourly watch sent no message on them. In the 288 fortnights with a change, the monitoring named a wrong cause once. On the day on which 30% more cards joined a bank, it said so and added that the scorecard finds less of the fraud.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/detection-dark.svg">
  <img alt="Day of the first right verdict for twelve changes at six banks. At full strength seven changes are found on the first day everywhere, the others within four days. Weak concept drift is not found within two weeks at most banks." src="images/charts/detection-light.svg">
</picture>

At full strength seven of the twelve changes are found on their first day at all six banks, and the other five within four days. At half strength every change is still found at every bank, and the new kind of fraud takes 5 to 12 days. Small concept drift is the hard case. If fraudsters learn only a quarter as much, the scorecard finds 71% of the frauds in place of 79%, and two weeks of reports are too few to tell this from chance at five of six banks.

The hourly watch is faster where the payments themselves change. At full strength it sent its message 4 or 5 hours after the data broke, after 4 to 7 hours for moved shopping, higher prices, new customers and the new habit, and after 28 to 43 hours for a wave of fraud, at five of six banks. It cannot see that fraudsters learn, because nothing in the payments of an hour shows it.

Faults end as well. In the calm weeks of the twelve banks, the study adds faults of three lengths to each of the six signals: small ones, such as 15% fewer payments, and large ones, such as 40% fewer.

| A fault of | Noticed | Called over too early | Its end noticed |
| --- | ---: | ---: | --- |
| 4 hours | 408 of 1,152 | 0 | all 408, half of them within 3 hours, the last one after 11 |
| a day | 1,078 of 1,152 | 0 | all 1,078, half of them within 3 hours, the last one after 31 |
| ten days | 1,144 of 1,152 | 2 | 1,143, half of them within 3 hours, the last one after 46 |

Of 576 small faults, the watch noticed 20 that lasted four hours and 502 that lasted a day.

### What each cause looks like

The table has the medians of six banks and 14 days, for changes at full strength. The usual number of alerts and of cards with reported fraud is 1. Bold values are beyond a limit.

| Change | Failed checks of the data | Features that moved | Alerts | Cards with reported fraud | Of these, with an alert | The finding |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Nothing changes | 0 | 0 | 0.9 | 0.9 | 66% | Everything is as usual |
| Shopping moves online | 0 | **6** | 1.3 | 1.0 | 69% | Payments look different |
| Prices rise | 0 | **5** | 1.1 | 1.0 | 67% | Payments look different |
| The holidays begin | 0 | **2** | 1.2 | 1.0 | 66% | Payments look different |
| New customers arrive | 0 | **4** | 1.1 | 1.0 | 63% | Payments look different |
| Fraudsters learn | 0 | 0 | 0.8 | 1.0 | **28%** | The scorecard finds less of the reported fraud |
| A new kind of fraud | 0 | 0 | 0.8 | 1.0 | **44%** | The scorecard finds less of the reported fraud |
| A new habit | 0 | **8** | **7.5** | 0.9 | 69% | More alerts, and no more fraud than usual |
| A wave of fraud | 0 | 0 | 1.7 | **2.8** | 73% | More cards with fraud than usual |
| Devices go missing | **2** | **1** | **3.2** | 1.0 | 62% | Online shops stopped sending the device |
| Cents for euros | **2** | **3** | **3.8** | 1.0 | 72% | Shops send their amounts in cents |
| Reports pile up | 0 | 0 | 0.9 | **0.1** | too few | Few cards with reported fraud |
| Reports get lost | 0 | 0 | 0.9 | **0.3** | 54% | Few cards with reported fraud |

Most rows have a pattern of their own. Two pairs look alike: the two ways in which fraud changes, and the two kinds of trouble with reports. The list of missed payments tells the first pair apart. For the second pair, look at the days of the week before: late reports fill them up within two weeks, and lost ones leave them as they are.

### Estimate and truth

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/estimate-dark.svg">
  <img alt="Share of the fraud that the scorecard finds: true, estimated from the scores, and among the reported cards, for a calm bank and twelve changes. The estimate is far too high when fraudsters learn." src="images/charts/estimate-light.svg">
</picture>

The chart has three answers to one question: how much of the fraud the scorecard finds. Gray is the truth, which only the simulator knows. Blue is NannyML's estimate, made from the scores of the day. Orange is the share of the reported cards that had an alert. It counts cards in place of payments, and a call by mistake counts as well, so it says 66% on calm days, where the truth is 79%.

In eight of the thirteen rows the estimate is 3 to 9 points below the truth. In the other five it is off by 10 points or more, for three reasons:

- Missed thefts look like ordinary payments, so their scores promise no fraud. When fraudsters learn, the estimate falls to 61% and the truth to 42%. In a wave the estimate even rises to 89%, because the additional thefts with an alert have high scores and the missed ones do not.
- A new habit of honest people gets high scores. The estimate takes these alerts for fraud that was found, and rises to 91%. The truth stays at 79%.
- A missing device gives points to genuine payments. At one of the banks 18,000 payments in place of 4,000 got a score between 1% and 30%. The estimate takes a part of them for missed fraud and falls to 59%. The truth is 75%.

The orange mark falls with the truth when the fraud changes, and stays near its usual level when honest people do something new. When reports pile up, too few of them arrive to compute a share, so the mark is missing. The monitoring therefore rests its verdict on the reports and shows the estimate next to them.

## What it cannot see

- Fraud that nobody reports. One victim in six never calls, and no monitor hears of it.
- A small change of the fraud, for some weeks. The square root in the formulas is the reason: half the effect needs four times the reports.
- A second problem behind broken data. It appears when the data is whole again.
- Seasons. The reference has 14 days of one winter. A finding about moved inputs in every December would be right and of little use.
- What a new reference already contains. If somebody sets one while the scorecard misses fraud, missing it becomes the usual state.
- The right limits for another bank. They were chosen for 47,000 payments and 60 reports a day. With fewer of them the limits based on chance grow by themselves, and the others need a new study.

## The pages

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/screenshots/watch-fraud-dark.png">
  <img alt="The page Fraud found: reported fraud with an alert day by day against its usual range, the points of stolen cards per feature, and the missed payments." src="images/screenshots/watch-fraud-light.png">
</picture>

| Page | What it is for |
| --- | --- |
| Overview | The finding, the four questions, every day so far, the last ten days by the hour, and the messages |
| Data | Every check with its history, and the shops behind a failed one |
| Inputs | The features by how far they moved, the values of each one against the test, and the full report of Evidently |
| Score | Alerts, the distribution of the scores, and the features that moved them |
| Fraud found | Reports against estimates, fraud by the day of the payment, what gives a stolen card away, and the missed payments |

A selected day stays selected on all pages, and it is part of the address. "Explain the charts" adds a note with its sources to each chart. [Model watch](../model_watch) is the program behind the pages.

## Look into it yourself

The verdicts are rows in PostgreSQL. This shows the last ten days with the state of the four questions. A calm day has no finding:

```bash
docker compose exec postgres psql -U fraud -c "
  SELECT day, states ->> 'data' AS data, states ->> 'inputs' AS inputs, states ->> 'score' AS score,
         states ->> 'fraud' AS fraud, one ->> 'title' AS finding, one ->> 'since' AS since
  FROM monitoring.days LEFT JOIN jsonb_array_elements(findings) AS one ON true
  ORDER BY day DESC LIMIT 10"
```

The service has the API of every MageML service. This judges the days that are waiting, at once:

```bash
curl -X POST -H "Authorization: Bearer local-only" \
  "http://127.0.0.1:8091/v1/pipelines/judge_days/runs?wait=120"
```

## References

1. J. Gama, I. Žliobaitė, A. Bifet, M. Pechenizkiy, A. Bouchachia, ["A survey on concept drift adaptation"](https://doi.org/10.1145/2523813), ACM Computing Surveys 46(4), 2014.
2. J. Lu, A. Liu, F. Dong, F. Gu, J. Gama, G. Zhang, ["Learning under Concept Drift: A Review"](https://arxiv.org/abs/2004.05785), IEEE Transactions on Knowledge and Data Engineering 31(12), 2019.
3. Z. C. Lipton, Y.-X. Wang, A. Smola, ["Detecting and Correcting for Label Shift with Black Box Predictors"](https://arxiv.org/abs/1802.03916), ICML, 2018.
4. Board of Governors of the Federal Reserve System, FDIC and OCC, ["Supervisory Guidance on Model Risk Management"](https://www.federalreserve.gov/supervisionreg/srletters/sr2602.htm), attachment to SR 26-2, 17 April 2026.
5. A. Dal Pozzolo, G. Boracchi, O. Caelen, C. Alippi, G. Bontempi, ["Credit Card Fraud Detection: A Realistic Modeling and a Novel Learning Strategy"](https://doi.org/10.1109/TNNLS.2017.2736643), IEEE Transactions on Neural Networks and Learning Systems 29(8), 2018.
6. S. Rabanser, S. Günnemann, Z. C. Lipton, ["Failing Loudly: An Empirical Study of Methods for Detecting Dataset Shift"](https://arxiv.org/abs/1810.11953), NeurIPS, 2019.
7. J. Białek, J. Kivimäki, W. Kuberski, N. Perrakis, ["Estimating Model Performance Under Covariate Shift Without Labels"](https://arxiv.org/abs/2401.08348), 2024.
8. NannyML, ["Estimation of Performance of the Monitored Model"](https://nannyml.readthedocs.io/en/stable/how_it_works/performance_estimation.html).
9. F. J. Anscombe, ["The Transformation of Poisson, Binomial and Negative-Binomial Data"](https://doi.org/10.1093/biomet/35.3-4.246), Biometrika 35, 1948.
10. A. Bifet, R. Gavaldà, ["Learning from Time-Changing Data with Adaptive Windowing"](https://doi.org/10.1137/1.9781611972771.42), SIAM International Conference on Data Mining, 2007. The implementation is from J. Montiel and others, ["River: machine learning for streaming data in Python"](https://arxiv.org/abs/2012.04740), 2020.
11. C. Truong, L. Oudre, N. Vayatis, ["Selective review of offline change point detection methods"](https://arxiv.org/abs/1801.00718), Signal Processing 167, 2020.
12. E. S. Page, ["Continuous Inspection Schemes"](https://doi.org/10.1093/biomet/41.1-2.100), Biometrika 41(1/2), 1954.
