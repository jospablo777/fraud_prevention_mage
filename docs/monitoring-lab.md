# The monitoring lab

A model in production meets problems that a book can only describe. In this lab you cause them. You change the simulated bank, watch what the [monitoring](monitoring.md) makes of it, and compare its verdict with what you did.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/lab-dark.svg">
  <img alt="You change the bank on the page, with a file or through the API. Twelve changes act on purchases, attacks, messages and reports of a simulated day. The monitoring sees payments, scores and reports. You compare its verdict with what you did." src="images/diagrams/lab-light.svg">
</picture>

## A first lesson

1. Run `make up` and open http://127.0.0.1:8502. The first start takes a few minutes, because the bank sends six weeks of payments and the monitoring learns from two of them what is usual. The page shows how far it is.
2. Open Lessons and start "Devices go missing". The bank sends nine days at full speed. On the third day a payment page begins to forget the device.
3. Open Overview. Which question turned red first, and which ones followed? Click on the days in the grid.
4. Open Data and find the shops behind it. Then look at Score: which feature gave the additional alerts?
5. Go back to Lessons and read the answer. The page Changes shows what happened next to what the monitoring said.

The verdicts of a lesson are there one to two minutes after its start.

| Lesson | What happens at the bank |
| --- | --- |
| A calm fortnight | Nothing. How far do the numbers move by themselves? |
| Prices rise | Every purchase costs 40% more |
| Devices go missing | A payment page forgets a field, and somebody repairs it four days later |
| The holidays begin | Three times as many cardholders travel, for ten days |
| Fraudsters learn | Within a week, thieves copy the habits of their victims far more often |
| A new habit | Players buy game credits in small, quick payments, as only bots used to do |
| A wave of fraud | Three times as many attacks, in the known ways |
| Silence | Most reports of fraud never arrive |
| Two at once | A season and a new kind of fraud begin in the same week |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/lessons-dark.svg">
  <img alt="The nine lessons as rows over sixteen days. Eight of them change the bank from the third day on. Prices, holidays and a new habit change the purchases. Fraudsters learn, step by step until the ninth day, and a wave of fraud change the attacks. The missing devices change the messages for four days. Silence changes the reports. In the last lesson the holidays begin on day 3 and a new kind of fraud on day 5." src="images/charts/lessons-light.svg">
</picture>

The height of a bar is the strength of the change. Every lesson has a story, a task and an answer. Each one is a file in [scenarios](../scenarios), so you can change them and add your own.

Above the lessons stands a mystery. The bank starts a change that nobody names. You skip a week, look at the monitor and choose one of twelve answers. The page tells whether you are right and how long the monitoring took.

## Change the bank on the page

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/screenshots/watch-bank-dark.png">
  <img alt="The page How a day is made at the step Attacks. Three sliders change what thieves do. Charts compare today with a calm day: 96% of the attacks now happen where the cardholder is, and 35% use a known device." src="images/screenshots/watch-bank-light.png">
</picture>

"How a day is made" follows the simulation in five steps: who pays, what they pay, who steals, what a message holds, and who calls the bank. Each step has sliders. They change a copy of today and show it next to the calm day, about 0.2 seconds later. "Let it happen" starts the change at the bank, from the next morning on.

"Changes" starts one change with its strength and its shape, and ends it, as somebody does who repairs a fault. It shows the change and the verdicts on one time axis. Below them it shows what no bank knows: what became of every theft.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/screenshots/watch-changes-dark.png">
  <img alt="The page Changes. Fraudsters learn from 4 March on, and the monitor calls from 8 March on. Below, the share of all thefts with an alert falls from about 75% to 30%. The share among the reported thefts falls with it, and the share that the scores promise falls only to about 60%." src="images/screenshots/watch-changes-light.png">
</picture>

In this example the thieves needed a week to change their ways, and the monitoring noticed on the fifth day. The line "Of all thefts, in truth" is what happened. The reports followed it down, and the estimate from the scores fell only to about 60%. The second chart says who got through in the last seven days. Before the change the scorecard found 72% of the account takeovers and 66% of the cloned cards. In the 20 days at full strength it found 5% and 2%, because these thieves pay from a known device or in the victim's own city. Payments with a lost card were never found, neither before nor after.

"A cardholder" shows four weeks of one card with the thefts among its payments. No bank has this page.

A simulated day takes 24 minutes. The buttons at the top send a day, three days or a week at full speed. The verdicts are the same as without the hurry, because each one uses only what was known at the end of its day.

## Change the bank with a file

```yaml
# yaml-language-server: $schema=../contracts/scenario.schema.json
title: Thieves in the holiday season
story: Many people travel, and a new kind of fraud arrives.
task: Which of the two findings needs somebody today?
skip_days: 14
changes:
  - kind: travel_season
    shape: temporary
    days: 10
    first_day: 3
  - kind: remote_access
    strength: 0.5
    first_day: 5
incidents:
  - kind: testing_campaign
    day: 6
    hour: 14.5
```

| Field | Meaning |
| --- | --- |
| `title`, `story`, `task`, `answer` | texts for the page Lessons |
| `skip_days` | days that the bank sends at full speed after loading the file |
| `changes` | `kind` from the table below, `strength` above 0 up to 1, `shape`, `days` for the shape, `first_day`, `last_day` if somebody repairs it, `hidden` if the page should not name it |
| `incidents` | bursts of attacks or broken messages on one day: `testing_campaign`, `number_leak`, `remote_access`, `malformed` |
| `bank` | `seed`, `cards`, `payments_per_day`, `imitation`, `fraud_share` and `history_days`, for a new bank |
| `speed` | simulated seconds per second |

There are four ways to use a file:

| You want to | Do this |
| --- | --- |
| offer it as a lesson | put it into the folder `scenarios`. The page finds it there |
| load it into the running bank | `make scenario FILE=scenarios/my-lesson.yaml`, or "Load a file" on the page Changes |
| start a new bank with it | `make clean`, then `make up SCENARIO=my-lesson` |
| save what you made with the mouse | "Show this bank as a file" on the page Changes |

Day 1 is the next day of a running bank, and the first live day of a new one. The section `bank` only works for a new bank, because the payments of the old one are already in Kafka. The simulator says so if a file asks for another bank.

Editors with support for YAML schemas complete the names and explain the fields. The first line of the example tells them where the schema is. A mistake never reaches the bank. The simulator names the field with the mistake, and what is in force stays in force.

## Twelve changes

The sizes are those at full strength. Everything below that is a share of them.

### Data drift: payments look different

| `kind` | What happens | In the real world |
| --- | --- | --- |
| `online_shopping` | Half of the visits to shops become online payments | "Online payments accounted for 7% and 17% of day-to-day payments in 2019 and 2022 respectively, while the corresponding share in 2024 was 21%." [[1](#references)] |
| `price_rise` | Every purchase costs 40% more | "European Union annual inflation was 11.5% in October 2022" [[2](#references)]. The lab does in a day what took years |
| `travel_season` | Three times as many cardholders are abroad | Cardholders change their behavior, "e.g., during holidays they purchase more and differently from the rest of the year" [[3](#references)] |
| `new_customers` | 30% more cards pay, and the stream knows nothing of their past. They stay when the change ends | A bank takes over the customers of another one |

### Concept drift: the same payment means something else

| `kind` | What happens | In the real world |
| --- | --- | --- |
| `careful_fraudsters` | A thief copies each habit of the victim (city, device, shop, hour) with a chance of 95% in place of 35% | Professional fraudsters "evolve their modus operandi over time to approximate legal forms and to counter detection systems" [[4](#references)] |
| `remote_access` | 70% of the attacks that do not come from bots go through the victim's own phone | "Sometimes the criminal requests remote access to the victim's computer as part of the scam" [[5](#references)] |
| `game_credits` | 3% of the cardholders buy game credits every day, in several small payments three minutes apart | After the start of the pandemic, "machine-learning models trained on normal human behavior are now finding that normal has changed" [[6](#references)] |

### Label shift: more of the same fraud

| `kind` | What happens | In the real world |
| --- | --- | --- |
| `fraud_wave` | Three times as many attacks, in the known ways | "2025 saw an 11 per cent increase in card fraud case volumes" [[5](#references)] in the United Kingdom |

### Broken data: the messages are wrong

| `kind` | What happens | In the real world |
| --- | --- | --- |
| `missing_devices` | 80% of the online shops send no device | A code change "introduces a bug that pins the value of a specific int feature to -1 for some slice of the serving data" [[7](#references)] |
| `amounts_in_cents` | 10% of the shops send cents in place of euros | The type of the field stays right and its meaning changes. Checks on the values, as Schelter and others describe them, are made for this [[8](#references)] |

### Trouble with labels: the bank does not hear of the fraud

| `kind` | What happens | In the real world |
| --- | --- | --- |
| `slow_reports` | Somebody records a report 5 to 15 days late | Most labels come "with a substantial delay, a problem known as verification latency" [[3](#references)] |
| `lost_reports` | 70% of the reports are never recorded | A form, a queue or an interface stops working, and nobody misses its messages |

The sizes are choices for teaching: large enough to see within a week, small enough to be believed. The quotes show that such changes exist. They do not justify the numbers.

### Shapes

A change is `sudden`, `gradual`, `temporary` or `recurring`. The field `days` says how long a gradual change grows, how long a temporary one stays, and how long each part of a recurring one lasts. Lu and others distinguish almost the same forms: sudden, gradual, incremental and reoccurring [[9](#references)].

The shape matters for the monitor. In [the study](monitoring.md#how-well-it-works) a sudden change of the thieves' habits was found on the first or second day. The same change growing over 14 days was found on the seventh to ninth.

## Tell the causes apart

The table [What each cause looks like](monitoring.md#what-each-cause-looks-like) has the measured symptoms of all twelve. Go through them in this order:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/causes-dark.svg">
  <img alt="Six questions, one below the other. If a check of the data failed, the data is broken. Fewer reports with as many alerts as before: the reports are late or lost. Fewer of the reported cards with an alert: the fraud has changed. More reports with the usual share of alerts: a wave of fraud. Many more alerts and no more fraud: honest people do something new. Only the inputs moved: payments look different. Six times no: everything is as usual." src="images/diagrams/causes-light.svg">
</picture>

1. If a check of the data failed, repair the data first, whatever else moved.
2. If fewer cards report fraud while the alerts stay the same, the reports are late or lost. Had the fraud gone, the alerts would have fallen too.
3. If fewer of the reported cards had an alert, the fraud has changed. The points on the page Fraud found say which habit the thieves no longer break.
4. If more cards report fraud, and as many of them had an alert as before, it is a wave.
5. If there are many more alerts without more fraud, honest people do something new. The points on the page Score say what.
6. If only the inputs moved, watch the reports, and leave the scorecard alone as long as they are as usual.

## For a class

- Let everybody predict first. Show the story of a lesson, and ask which of the four questions will turn red and on which day. Then start it.
- Hide the truth. A change with `hidden: true` in a file appears on the page Changes without its name, until somebody clicks "Reveal".
- Compare limits. Change `SMALLEST_SHIFT` in [compare_inputs.py](../fraud_prevention_pipeline/transformers/compare_inputs.py) or `FURTHEST` in [count_reports.py](../fraud_prevention_pipeline/transformers/count_reports.py), and run `make bench-monitor`. How many false alarms does an earlier discovery cost?
- Look at the same day with other eyes. The page Inputs opens Evidently's own report on it. Its preset for data drift counts the columns that moved, and says nothing about fraud.

## Add a change of your own

1. Add a `Kind` to `KINDS` and a field to `Levels` in [changes.py](../data_synthesizer/src/data_synthesizer/changes.py).
2. Use its level in `purchases.py`, `attacks.py`, `faults.py` or `reports.py`. At level 0 the day has to stay as it was, bit by bit. A test checks that for every kind.
3. Write the schema again: `uv run --directory data_synthesizer python -m data_synthesizer.scenario > contracts/scenario.schema.json`.
4. Start it and see what the monitoring says. If none of its causes fits, add a rule to [diagnose.py](../fraud_prevention_pipeline/transformers/diagnose.py).
5. Name the expected cause in `CAUSES` of [benchmarks/monitor.py](../benchmarks/monitor.py) and run `make bench-monitor`. The study then includes it.

The pages Changes and Lessons find the new kind by themselves, because they ask the simulator for the list. For a slider on "How a day is made", add its name to `STEPS` in [bank.js](../model_watch/src/model_watch/web/pages/bank.js) and to `STEP_OF` in [changes.js](../model_watch/src/model_watch/web/pages/changes.js).

## What the lab leaves out

The thieves of the lab change when you say so. They do not learn from the payments that were stopped, and they never go away because a bank got too hard. Nobody moves house, and no shop closes. The bank has one scorecard, so a new release and its comparison with the old one are up to you: `make train` makes one.

## References

1. European Central Bank, ["Study on the payment attitudes of consumers in the euro area (SPACE) – 2024"](https://www.ecb.europa.eu/stats/ecb_surveys/space/html/ecb.space2024~19d46f0f17.en.html), December 2024.
2. Eurostat, ["Annual inflation up to 10.6% in the euro area"](https://ec.europa.eu/eurostat/en/web/products-euro-indicators/-/2-17112022-ap), 17 November 2022.
3. A. Dal Pozzolo, G. Boracchi, O. Caelen, C. Alippi, G. Bontempi, ["Credit Card Fraud Detection: A Realistic Modeling and a Novel Learning Strategy"](https://doi.org/10.1109/TNNLS.2017.2736643), IEEE Transactions on Neural Networks and Learning Systems 29(8), 2018.
4. C. Phua, V. Lee, K. Smith, R. Gayler, ["A Comprehensive Survey of Data Mining-based Fraud Detection Research"](https://arxiv.org/abs/1009.6119), 2010.
5. UK Finance, ["Annual Fraud Report 2026"](https://www.ukfinance.org.uk/system/files/2026-06/UK%20Finance%20Fraud%20Report%202026.pdf), pages 14 and 44. Page 10 says that criminals now use remote access less often than before.
6. W. D. Heaven, ["Our weird behavior during the pandemic is messing with AI models"](https://www.technologyreview.com/2020/05/11/1001563/covid-pandemic-broken-ai-machine-learning-amazon-retail-fraud-humans-in-the-loop/), MIT Technology Review, 11 May 2020.
7. E. Breck, N. Polyzotis, S. Roy, S. E. Whang, M. Zinkevich, ["Data Validation for Machine Learning"](https://mlsys.org/Conferences/2019/doc/2019/167.pdf), MLSys, 2019.
8. S. Schelter, D. Lange, P. Schmidt, M. Celikel, F. Biessmann, A. Grafberger, ["Automating Large-Scale Data Quality Verification"](https://www.vldb.org/pvldb/vol11/p1781-schelter.pdf), Proceedings of the VLDB Endowment 11, 2018.
9. J. Lu, A. Liu, F. Dong, F. Gu, J. Gama, G. Zhang, ["Learning under Concept Drift: A Review"](https://arxiv.org/abs/2004.05785), IEEE Transactions on Knowledge and Data Engineering 31(12), 2019.
