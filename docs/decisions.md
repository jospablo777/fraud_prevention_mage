# Decisions

This page records why the system is built as it is. Each entry has a problem, the options, the choice with its reasons, how it is built, and its price. Michael Nygard proposed such records in 2011: "The motivation behind previous decisions is visible for everyone, present and future." [[1](#references)]

Numbers without a source were measured in this project. [Monitoring](monitoring.md#how-well-it-works) and the [benchmarks](../benchmarks/README.md) say how.

| About | Decisions |
| --- | --- |
| The monitoring service | [a service of its own](#monitoring-is-a-service-of-its-own), [results in tables](#the-results-are-tables), [Python 3.12](#the-whole-project-runs-on-python-312), [four libraries](#four-libraries-with-one-job-each) |
| The verdict on a day | [the reference](#the-reference-is-the-test-of-the-scorecard), [what a day may know](#a-verdict-uses-what-was-known-at-the-end-of-its-day), [comparing features](#features-are-compared-by-the-share-of-payments-that-moved), [reports](#reports-get-a-test-of-their-own), [drift and alarms](#drift-alone-raises-no-alarm), [one cause first](#one-cause-comes-first), [limits](#the-limits-were-tested-on-banks-that-did-not-set-them), [messages by the hour](#an-hourly-message-needs-a-size-that-matters) |
| The web app | [an app of its own](#model-watch-is-a-web-app-of-its-own), [the dashboard](#the-dashboard-has-what-a-bank-has), [own charts](#the-charts-are-part-of-the-project), [color](#gray-means-usual), [addresses](#the-address-of-a-page-holds-its-state), [the monitor watches itself](#the-monitor-shows-its-own-failures), [tests](#the-tests-open-every-page-with-real-results) |
| The lab | [changes as functions](#a-change-is-a-function-of-the-day), [scenario files](#a-scenario-is-a-file-and-the-pages-write-the-same-file), [sliders](#sliders-change-a-copy-of-today), [no shortcut to the truth](#the-monitor-never-reads-the-lab) |
| What an analyst sees | [colors of a traffic light](#the-risk-has-the-colors-of-a-traffic-light), [percentage points](#a-reason-is-worth-percentage-points), [bars](#the-reasons-are-bars-from-one-line), [counts](#a-probability-comes-with-100-payments-like-it) |
| The Case desk | [a third service](#the-answers-about-a-case-come-from-a-third-service), [an app for analysts](#analysts-get-a-web-app-of-their-own), [one model decides](#only-the-scorecard-decides), [the order of the cases](#red-cases-come-first), [unusual](#unusual-is-a-label-and-no-part-of-the-score), [what if](#a-what-if-moves-what-depends-on-it), [no range](#no-range-stands-beside-the-score), [practice](#practice-measures-whether-the-page-helps), [rules](#nobody-switches-on-a-rule-from-the-page) |
| The streams | [the Delta table](#the-payments-are-a-delta-table-that-duckdb-reads), [decisions of version 2.0](#the-other-choices) |

## The monitoring service

### Monitoring is a service of its own

The streams score a payment within milliseconds and must not stop. The monitoring reads weeks of payments at a time, needs large libraries, and may be a minute late. So it runs as a second MageML service with its own image, exported from the same project.

| Option | For | Against |
| --- | --- | --- |
| More pipelines in the scoring service | one container less | The image of the scoring would grow from 0.5 to at least 1.6 GB. An analysis that runs out of memory would stop the scores |
| A second MageML service | own image, own memory limit, own releases | up to 1 GB of memory while it fits its monitors |
| A program with its own scheduler | free choice of tools | a second way to schedule, log, repeat and test next to MageML |

[pyproject.toml](../fraud_prevention_pipeline/pyproject.toml) has a group of libraries per service, and the [Dockerfile](../fraud_prevention_pipeline/Dockerfile) a target per service. Both services share the modules for features and scores, so the monitoring explains a score with the function that made it. It reads the Delta table and the reports of fraud, writes to a schema of its own, and the scoring never waits for it.

### The results are tables

A verdict is used by the web app, by the messages to people and by the next verdict, which has to know since when a problem lasts. All of them read the PostgreSQL schema `monitoring`.

| Option | For | Against |
| --- | --- | --- |
| The web app computes on request | no storage | Every visitor waits, and the app needs the libraries of the monitoring |
| Prometheus | made for numbers over time | A verdict has sentences and evidence. The clock here is simulated, and a day can be judged twice |
| The workspace of Evidently | comes with pages | It holds the reports of Evidently only |
| Tables in the database that is there | SQL, transactions, one backup | the schema is a contract between two programs |

The key of each row has the version of the scorecard and the day. A second verdict on a day replaces the first one in the same transaction as its measurements, so a run can be repeated at any time. The web app reads over a connection that cannot write. Its tests create the tables with the definitions of the pipelines, so a change that the pages do not know about fails a test.

### The whole project runs on Python 3.12

NannyML 0.13.1 supports Python up to 3.12. The images of version 2.0 used 3.14.

One version for all services means one set of lock files, one version to test and one to debug. The speed does not depend on it: with 3.12 the scoring service took 24,243 and 25,046 payments a second in two runs, with 3.14 it took 23,343 and 24,591. The code still runs on 3.14. CI tests both, and leaves out the tests that need NannyML on the newer one.

The price is two years of security fixes: they end in October 2028 for 3.12 and in October 2030 for 3.14. Evidently 0.7.23 adds a second limit, because it does not start with pandas 3.1. [Python versions](python-versions.md) has the details.

### Four libraries with one job each

Many libraries test for drift. Several of them on the same question would give several answers, so each has one job.

| Question | Answered by | Reason |
| --- | --- | --- |
| Did a feature or the score change, day by day? | [NannyML](https://github.com/NannyML/nannyml) | It compares periods of time with a reference and derives its limits from it |
| How much fraud does the scorecard find, before any report? | NannyML, with its confidence-based estimate | None of the others estimates performance without labels |
| Are the payments of a day complete and valid? | [Evidently](https://github.com/evidentlyai/evidently) | It counts missing, unknown and extreme values, each with a test, and it writes a report for people |
| Did a signal change within a day? | [River](https://github.com/online-ml/river), with ADWIN | It works on a stream and needs no window of a fixed length |
| In which hour did that begin? | [ruptures](https://github.com/deepcharles/ruptures) | It looks back and splits the hours where the mean changed |
| Is that over? | [Page's test](../fraud_prevention_pipeline/transformers/find_shifts.py), written for this project | It knows the usual level and needs [three hours in place of a day](#the-end-of-a-change-has-a-test-of-its-own) |
| Did the reports of fraud change? | [a block of this project](../fraud_prevention_pipeline/transformers/count_reports.py) | None of the four compares labels that arrive over weeks |

A comparison of open source tools on the data of two buildings came to a similar division: "Evidently AI stands out for its general data drift detection, whereas NannyML excels at pinpointing the precise timing of shifts and evaluating their consequent effects on predictive accuracy." [[2](#references)]

Some candidates were left out:

- Alibi Detect has many detectors. Its Business Source License says of itself that it "is not an Open Source license" [[3](#references)], and the monitoring was meant to be open source.
- KSWIN and Page-Hinkley, two other detectors of River, did worse than ADWIN on the same hours of four banks.
- NannyML can compress all features with a principal component analysis and compare the error of the way back. On four banks this found one change that the single features missed, a new habit at half strength, and the number of alerts shows that one as well. It missed that shopping moved to the internet.
- MageML has monitors for NannyML and Evidently of its own. They run on its server, and an exported service does not include them.

## The verdict on a day

### The reference is the test of the scorecard

Every comparison needs a "before".

| Option | For | Against |
| --- | --- | --- |
| The days of the training | many of them | The model has seen them, so it does better there than it ever will again |
| The last few weeks | always recent | A slow change becomes the new "before", and nobody hears of it |
| The days of the test | The scorecard was released because of its results on them | They stay the same until the next scorecard |

The scorecard file names its test days, 42 to 55. The pipeline `set_reference` takes their payments from the lake once per version, and fits the monitors. On the volume of the service it keeps what later days are compared with: the monitors, the usual values of each shop and of the reports, and a sample of 20,000 payments. The lake may forget these days later.

A fixed reference knows no seasons. Each December would look like drift, and that is one reason for drift to be [no alarm](#drift-alone-raises-no-alarm). It also gets old: in a bank that ran for five simulated months, harmless findings began [after twelve weeks](monitoring.md#the-reference). Somebody can then set a new one by hand. The pipeline does not do it by itself, for the reason in the second row of the table.

### A verdict uses what was known at the end of its day

Reports of fraud arrive for weeks. A verdict that uses all of them is right more often, and says nothing about what the monitor would have known in time.

The verdict on a day therefore uses the payments and the reports up to its end. It is the same whether the day was judged at once or a week later. The delays in [the measurements](monitoring.md#how-well-it-works) are real ones, and the lab can skip two weeks and still show what each morning would have brought. A day of the bank goes from 04:00 to 04:00 UTC, because the fewest cards pay at that hour.

`days_to_judge` compares the number of payments and reports that a verdict knew with the number that is there now. After an outage the late rows change these counts, and the days get a new verdict without anybody asking for it.

### Features are compared by the share of payments that moved

NannyML's guide suggests: "We suggest Jensen-Shannon distance or Wasserstein distance for continuous features." [[4](#references)] This project uses the Kolmogorov-Smirnov statistic for numbers and the L-infinity distance for names. Two measurements and one reader speak for them:

- With Jensen-Shannon and the usual limit of three standard deviations, the feature `hour_share` was outside on 18 of 21 calm days. It grows a little as the profiles of the cards fill, and its reference days hardly vary.
- On 84 calm days of four banks no feature moved by more than 0.030. At full strength, each of the seven changes of purchases and messages moves at least one feature by 0.07 to 0.33. New kinds of fraud, a wave of fraud and trouble with the reports move none by more than 0.02.
- A value of 0.12 has a meaning for people: at least 12% of the payments moved to other values.

A feature counts as moved above the largest of three limits: NannyML's own, 0.04, and what chance does to a small bank (2 / √payments). Chance alone passes the last one on one day in 1,500 or fewer [[5](#references)].

The statistic is blind in the tail. If the largest 1% of the amounts explode, it moves by 0.01. That is why another check counts the amounts above the 99.9% quantile.

### Reports get a test of their own

The usual way to measure a model is to wait for the labels. After a day the bank knows 58% of the frauds, and after a week 73%. A verdict that waits for a week comes after a week of missed fraud.

The monitoring compares with what is *usually* known so soon after a payment. From the days of the reference it learns how many cards per payment have reported fraud after 0, 1, 2 and more days, with and without an alert. Then two questions have an answer on the first evening:

| Question | Statistic | Low | High |
| --- | --- | --- | --- |
| Are there as many cards with fraud as usual? | z = (T / E − 1) / √(1/E + 1/n) | reports are late or lost | a wave of fraud |
| Had as many of them an alert? | z = (C / T − p) / √(p·(1 − p)·(1/T + 1/n)) | the scorecard misses new fraud | |

T is the number of cards and E the usual one, C counts those with an alert and p is their usual share. The reference is a sample as well, and n is the number of its cards behind E and p, about 370 at this bank. Without the term 1/n a calm week is 1.3 standard deviations wide in place of 1. Both values are computed for the last 1, 2, 3, 5 and 7 days, and the furthest one counts against a limit of 3.5. On 84 calm days of four banks they went from −2.74 to 2.67.

The lake has more days than these 14, and with more cards the usual values would vary less. Two measurements speak against them:

- After a start with empty profiles the scorecard finds 54% of the reported cards in the first week, 64% in the second and 69% from the third on (mean of 38 banks). The early weeks lower what counts as usual.
- The lake drops its oldest days at some point. The same bank got a usual share of 67% in one run and of 69% in another, depending on how many days had left the lake when the reference was set.

A card counts once a day, however many payments a thief makes with it, because one theft is one event. Counting payments would have let a single long attack look like a trend.

### Drift alone raises no alarm

A finding is an alarm if somebody has to act, and a watch if it only says what changed. Broken data, missing reports, missed fraud and twice as many alerts are alarms. A feature that moved is a watch.

Google's book on site reliability gives the principle: "it's better to spend much more effort on catching symptoms than causes" [[6](#references)]. Shankar and others describe what happened at a company that alerted on the data: "this method produced too many false positive alerts, and ML engineers thus silenced them." [[7](#references)] The simulated bank shows the same. When all prices rise by 40%, several features move on the first day, and the scorecard finds as much fraud as before.

Whoever wants to hear about drift finds it on the page Inputs. The messages leave it out.

### One cause comes first

A payment page that forgets the device moves the feature `device_days`, the feature moves the scores, and the scores triple the alerts. Four red lights for one fault make people search in four places.

`diagnose` looks for broken data first, then at the reports, the fraud and the alerts, and last at the inputs. Broken data ends the search. What follows from a finding is marked as `follows` in the state of its question, with a sign of its own on the page. Each rule is a short function with its title, its explanation, its advice and the measurements behind it.

Rules see only what somebody thought of. If two faults happen on one day and one of them breaks the data, the other one waits until the data is whole again.

### The limits were tested on banks that did not set them

A limit that is chosen and tested on the same days looks better than it is. The limits come from the banks 1 to 4. [benchmarks/monitor.py](../benchmarks/monitor.py) then simulates the banks 11 to 22, with other people, shops and attacks, and runs the same blocks on them.

| Question | Answer |
| --- | --- |
| How often does it call without a reason? | On 1 of 336 calm days, and never by the hour |
| How fast is it? | At full strength, seven of twelve changes are named on their first day at all banks, the others within four days |
| How often does it name a wrong cause? | In one of 288 runs of 14 days with a change, for one day and next to the right one |
| What does it miss? | Weak changes of the fraud and of its reports. At half strength it found every change at all six banks. At a quarter it found the new kind of fraud, fraudsters who learn and lost reports at one bank each, and the holidays at five |

Lower limits would find weak changes earlier and call on more calm days. `make bench-monitor` measures both sides in 20 minutes, so anybody who changes a limit can see what it costs.

### An hourly message needs a size that matters

The first version of the hourly watch wrote a message about a probability that fell from 0.0025% to 0.0023%. The detector was right. With 2,000 payments an hour it sees changes that nobody needs to hear of.

River's detector still decides that something changed. A message follows only from a size on that a person would care about: 10% more payments, 50% more alerts, 3 more payments in 100 without a device. These numbers are choices, and they stand together at the top of [find_shifts.py](../fraud_prevention_pipeline/transformers/find_shifts.py).

### The end of a change has a test of its own

ADWIN compares newer hours with older ones. After a fault of four hours it has only these four to compare with, and it does not know which level is the usual one. So a short fault seemed to go on for weeks. [Page's test](monitoring.md#from-hour-to-hour) knows the usual level and asks for each hour which of the two it fits better.

For a comparison, 15 changes were added to the hours of a bank that ran for five simulated months, each at 40 places:

| | End noticed after a change of 4 hours | After a change of a day | Changes of ten days called over too early |
| --- | --- | --- | --- |
| ADWIN alone | 1 of 134 | 450 of 466, in 23 hours | none of 563 |
| Page's test, every hour alike | 134 of 134, in 3 hours | 459 of 466, in 4 hours | 12 of 563 |
| Page's test, hours weighted | 134 of 134, in 3 hours | 466 of 466, in 4 hours | 2 of 563 |

The times are medians. [Monitoring](monitoring.md#from-hour-to-hour) shows the test at work on one fault. At night there are few payments and each share varies more, so a night could look like the end of a change. The third row gives such hours less weight.

A change can also pause. The players of a new game buy their credits by day, and a quiet night looked like the end. So the test expects more alerts only where there are more payments, and from the second day on it compares with the same hours of the day before. If they were as quiet, the change goes on.

ADWIN still runs beside the test and finds a change that grows or shrinks. What follows a change is not always the usual level, and the first hours can lie far from it by chance. So another level needs as much evidence as an end.

[The study of the monitoring](monitoring.md#how-well-it-works) measures the third row on twelve other banks.

## The web app

### Model watch is a web app of its own

The dashboard runs on Streamlit. A page for the monitoring could have become another tab.

| Option | For | Against |
| --- | --- | --- |
| Streamlit | is there already, pages in Python only | "when something on the screen needs to update, Streamlit reruns your Python script from top to bottom" [[8](#references)]. The lab has sliders that move a chart while you drag, and one selected day links all charts |
| Shiny for Python | updates only what depends on an input | Linked charts, a grid of days and a view of a card's month would need custom JavaScript all the same |
| Grafana | dashboards and alerts for time series | It draws numbers over time. A verdict in words, evidence below it and a simulated bank to play with do not fit in its panels |
| The pages of Evidently | come with the library | They show the reports of Evidently, and neither reports of fraud nor causes |
| A web app with a small API | free layout, instant response, 85 kB of compressed scripts in total | The project has to write and test the pages itself |

The server is a FastAPI program that reads tables. It needs no pandas and no library of the monitoring, and its image has 198 MB. The pages are JavaScript modules with [Preact](https://preactjs.com), which "fully supports building applications without" a build step [[9](#references)]. The browser loads the files as they are in the folder. Nobody needs Node.js to change them, and there is no bundle to keep in step with its source.

One app holds the monitor and the lab. Two would show the same timeline twice, and a lesson is about looking from one to the other. In the code they are apart: without the address of a simulator the pages of the lab do not exist.

### The dashboard has what a bank has

In version 2.0 the dashboard had a page to control the simulator. A visitor of this project needs one, and an analyst at a bank has nothing like it.

Everything about the simulated bank is in Model watch now: its clock, its incidents and changes, its scenario files, and what became of every theft. The dashboard, the streams and the monitoring get only what a bank has. Whoever puts real payments in the place of the simulator can keep all three, and starts Model watch without the address of a simulator.

The dashboard stays on Streamlit. It shows the bank live in tables and a few charts, and a script that runs again after a click is fast enough for them. For the work on a case there is [an app of its own](#analysts-get-a-web-app-of-their-own). Its page Model health begins with the verdict of the monitoring and links to Model watch. The price is a second address for a visitor to know. The first page of the dashboard has a button for it.

### The charts are part of the project

[plot.js](../web_kit/kit/plot.js) draws axes, lines, bars, limits and events in 256 lines. Compressed it has 4 kB. ECharts 6.1 has 368 kB and Plotly 4.4 has 1,443 kB.

Size is the smaller reason. A chart of the monitoring always shows the same things: a value, its usual level, its limits, the selected day, and the events of the lab. As one component it does that the same way on every page. Every chart has a table, a name for screen readers and a cursor for the arrow keys, because the component has them.

The price is that a new kind of chart has to be written first.

### Gray means usual

On most days nothing is wrong, and the page should look like it. Usual values are gray. Two colors mean "changed" and "needs attention". They appear with an icon and a word. The line of a measurement takes one of them only while its own value has changed or needs attention. Research for the displays of control rooms recommends the same: neutral backgrounds, and color for what is abnormal [[10](#references)].

The order of a page follows Shneiderman's rule, "overview first, zoom and filter, then details on demand" [[11](#references)]: a sentence, four questions, a grid with all days, then the page of a question.

### The address of a page holds its state

Page, selected day and selected feature are part of the address. A link in a message or a chat opens exactly what its author saw, and the back button works.

The pages ask for news every few seconds. The server answers with a hash of the content as `ETag`, and with an empty `304` if nothing changed [[12](#references)]. A connection that stays open (WebSocket or server-sent events) would save these requests and add a state that can break. All data of the monitor has 18 kB compressed.

### The monitor shows its own failures

A monitor that has stopped looks like a healthy model. So the page asks the service for its last runs. A pipeline that failed, a service that does not answer and a verdict that is late get a notice above everything else.

The addresses of the app are guarded as well, although it only listens on this computer. Another web site open in the same browser could send requests to it. The server refuses changes that come from another site, going by the header `Sec-Fetch-Site` [[13](#references)]. The report of Evidently is a large page of foreign scripts, so it runs in a sandbox without access to the app.

### The tests open every page with real results

The tests of Model watch use no invented numbers. They fill a PostgreSQL with results that the real pipelines computed on a bank whose fraudsters learn, start the real API of the simulator, and open each page in Chromium: light, dark and on a phone. [axe-core](https://github.com/dequelabs/axe-core) looks for breaches of WCAG 2.2 on each of them [[14](#references)]. Another test opens the table behind every chart.

They need a browser and a database. `make test-postgres` brings the second one.

## The lab

### A change is a function of the day

The simulated bank computes each day from its seed. `make check`, the training and the previews depend on that, and drift must not break it.

A change therefore has a first day, a strength and a shape, and gives a level between 0 and 1 for each day. The code that makes purchases, attacks, messages and reports reads these levels. At level 0 it makes the payments of the calm bank, bit by bit. The alternative was to alter payments on their way to Kafka. That is simpler for a missing field and impossible for a thief who studies his victim.

Because a day can be computed alone, the lab shows what a change will do before anybody starts it. A preview of a day takes about 0.2 seconds.

### A scenario is a file, and the pages write the same file

The user can describe the bank and its changes in a YAML file, or with the mouse. Both end in the same model, checked by the same code. The page can export its state as a file, so an exercise that somebody clicked together can go to a colleague or into Git.

JSON would need no extra library. It has no comments and no long lines, and a teacher writes text. The [JSON Schema](../contracts/scenario.schema.json) comes from the code that reads the files. An editor with a YAML server uses it to complete names and mark errors, because the first line of each file names the schema [[15](#references)].

### Sliders change a copy of today

The page How a day is made has sliders for each step of the simulation. They change a copy of the current day and show it next to the calm one. The stream goes on without them. Whoever likes the result can start it as a change.

A slider that acts on the live bank would leave a trail of half-meant changes in six weeks of payments, and no way back.

### The monitor never reads the lab

The simulator knows who the thieves are and what was changed. The monitoring gets nothing of that. It has the payments, the scores and the reports, as a bank does. The page Changes puts the truth next to the verdicts. [truth.py](../model_watch/src/model_watch/truth.py) takes it from the simulator, a day of thefts at a time, and looks up which of them had an alert.

Changes can be hidden, and the lesson "mystery" starts one that nobody knows. The visitor guesses, the page reveals, and then shows how long the monitoring needed for the same answer.

## What an analyst sees

### The risk has the colors of a traffic light

A queue can hold hundreds of cases, and an analyst wants to see the likely thefts before reading a number.

| Option | For | Against |
| --- | --- | --- |
| Numbers only | exact | Forty rows have to be read one by one |
| A color that changes with every percent | no edges | Nobody has a name for the color of 30% |
| Three levels in green, amber and red | Everybody knows them from the street | 49% and 51% look further apart than 10% and 49% |

Stripe shows its customers the same combination, a score and three levels of risk [[16](#references)]. The edges come from what a probability means here. From 50% on, fraud is more likely than not. Below 5% are 998 of 1,000 payments. On the test days 95% of the red payments were fraud, 22% of the amber ones and 1 in 3,155 of the green ones ([model card](model-card.md#by-level-of-risk)).

Colors have two known weaknesses:

- About one man in twelve has a color vision deficiency, and the most common type makes red and green hard to tell apart [[17](#references)]. So the green has some blue in it, and the red and the amber differ in lightness. In a simulation of such eyes [[18](#references)] the three colors stay at least 10.5 apart in the light theme and 8.7 in the dark one, as distances in the color space Oklab [[19](#references)] times 100. A pure green and the same red are 2.5 apart. The level is also a word, a lamp at its own height and a mark on a scale, because WCAG asks that color is "not used as the only visual means of conveying information" [[14](#references)].
- People give too much weight to an edge between two colors. Two controlled studies on colored risk matrices found "preliminary evidence" for that, and the authors advise designers to consider matrices without color [[20](#references)]. So no level raises an alert. That depends on the expected loss: a payment of €2,000 gets one from a probability of 0.25%, which is green. Of all alerts 42% are green ones with a large amount. The level does sort the queue, where [red cases come first](#red-cases-come-first). That puts 51% before 49%, and the queue has other orders for whoever minds.

### A reason is worth percentage points

The scorecard adds points of log-odds, and one point multiplies the odds of fraud by 2.7. For a payment at 1% that is 1.7 percentage points, for one at 50% it is 23. So "+1 point" tells an analyst little.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/one-point-dark.svg">
  <img alt="The probability of fraud by the sum of the points, an S-shaped curve through the zones of low, medium and high risk. One more point adds 1.7 percentage points at 1%, 20 at 20%, 23 at 50% and 3.1 at 95%." src="images/charts/one-point-light.svg">
</picture>

| Option | For | Against |
| --- | --- | --- |
| The points as they are | exact, and they add up | The unit is log-odds |
| The points in front of an axis with probabilities, as in version 2.0 | They add up | From 0.1% to 1% is as long as from 50% to 91% |
| The share of a feature in the sum of the points, times the probability | simple | Two strong reasons that cancel each other out get shares of several hundred percent |
| One feature after the other, each with its step in probability | The steps add up | Another order gives other steps |
| Shapley values of the probability | They add up and need no order | Every set of features has to be computed |

A Shapley value is the mean over all orders, "the average marginal contribution of a feature value across all possible coalitions" [[21](#references)]. Shapley defined it for games in 1952 [[22](#references)], and Lundberg and Lee brought it to models [[23](#references)]. Their library SHAP offers the same choice of unit: with `model_output="probability"` "the SHAP values now sum to the probability output of the model" [[24](#references)].

For most models the values are estimates. Here the probability of any set of features follows from the sum of their points, so [risk.py](../fraud_prevention_pipeline/risk.py) computes all 131,072 sets of 17 features in 3 ms.

The price is that percentage points of two payments cannot be compared. At 99.9% ten strong reasons share 100 points, and each of them looks weaker than the only strong reason of a payment at 40%. The curves on the page How it decides keep the points of the scorecard, which mean the same for every payment. A percentage point also says what the model made of a value. It does not promise that the probability falls by as much with another value, although 91% of the people in an experiment read such bars that way [[25](#references)]. A line below the bars says so, and the page How it decides computes what another value would do.

### The reasons are bars from one line

Version 2.0 drew a waterfall, in which each bar begins where the one before ends. Three sources speak about that choice:

- A review of the research on charts explains that bars on a common axis can be compared by the position of their ends. With any other bar only the length is left, "a lower-precision channel" [[26](#references)].
- A team at a bank in Singapore writes that waterfalls "slow down alert triage, particularly when analysts must process hundreds of alerts per day" [[27](#references)].
- An experiment with 546 people found that "bar and waterfall plots perform equally well". Its authors tentatively suggest bars, because they are simpler [[25](#references)].

So the change costs no understanding, and it makes the lengths comparable. Red bars to the right raise the probability, and green bars to the left lower it. The sign of the number says the same.

In the dashboard ten features get a bar of their own, and in the Case desk seven to ten. At least two of them lower the probability if there are as many, because an analyst also needs what speaks for the cardholder. The others share one bar. The line below the bars adds everything up.

### A probability comes with 100 payments like it

"98.0%" is a claim of the model. Next to it the page counts what happened: "Of the 100 payments with the closest probability, 75 were reported as fraud".

People understand counts better than probabilities. In a study about a cancer test, 1 of 24 physicians found the right answer when the facts came as probabilities, and 16 of 24 others when they came as counts [[28](#references)]. A Cochrane review of 35 studies is more careful: "Natural frequencies are probably better understood than probabilities" [[29](#references)].

The count also tests the claim at every case. In one simulated bank, 10 of the 100 payments closest to 10% were reported as fraud, 31 at 30%, 57 at 50% and 75 at 98%. The last number stays below 98 because some victims never report a theft.

The payments come from three weeks whose reports have had another week to arrive. A bank in its first days has no such weeks, and the line is missing.

## The Case desk

[From a score to a decision](interpretation.md) has the research behind the page and the study that tested its parts. The entries here are about how it is built.

### The answers about a case come from a third service

The Case desk shows more than a score: whether a payment is unusual, what other models say, and how similar cases ended. This needs two more models, four weeks of payments and the outcome of old alerts.

| Option | For | Against |
| --- | --- | --- |
| The stream adds the answers to each alert | They arrive together | Every payment would wait for models that no decision needs |
| The app computes them on request | nothing to store | Every visitor would wait. The app would carry scikit-learn and CatBoost. The image with them has 1.21 GB, and that of the app 418 MB |
| More pipelines in the monitoring | one container less | Its pipelines run one after the other, so an alert would wait until the verdicts on a day are finished |
| A third MageML service | own image, own memory limit, own releases | up to 760 MB of memory. In a test, half of the answers came within 26 seconds of the alert, and the last of 78 after 93 |

The service `case-analysis` is exported from the same project as the other two. It needs no queue of tasks. `explain_cases` starts every minute and asks PostgreSQL for alerts without a row in `analysis.cases`, so after a pause it finds what it missed. Without this service the Case desk still has every case with its score, its reasons and its what-ifs, and names the answers that are missing.

### Analysts get a web app of their own

Version 2.0 had one page for cases in the dashboard, with a table and one chart.

| Option | For | Against |
| --- | --- | --- |
| More pages in the dashboard | one address less | Streamlit runs the script again after each input. "What if" has sliders that move a curve while you drag, and keys for the next case |
| More pages in Model watch | the charts are there | It is for the owners of the model and controls the simulated bank. A bank would give the two groups different rights |
| An app of its own | one page around one case | one more address |

Both web apps use the folder [web_kit](../web_kit), with the design, the charts, the guards of the server and the checks for the tests. So the browser needed no new library for the second app, and a repair in a chart reaches both. The dashboard keeps its review queue for a quick look. It has the same order and writes to the same table, and each case there has a link to the Case desk.

### Only the scorecard decides

With three models at hand, each of them could raise alerts.

| Option | For | Against |
| --- | --- | --- |
| Every model may raise an alert | One finds what another misses | In a trial of 35 days, the boosted trees would have added 24 alerts a day, and 5% of them were fraud. The label "unusual" would add 209 a day with 0.3% |
| The mean of the models | one number | Nobody can read its table of points, because boosted trees have none |
| The scorecard decides, and the others stand beside it | The reasons are the calculation itself. One policy is tested and monitored | A theft that only another model notices gets no alert |

The price is known from the study: of 753 frauds without an alert, 30 had the label. So the list "No alert" shows the most unusual of these payments each day, for an analyst with time. The rule for bots still raises alerts on its own, because it sees what no single payment shows.

### Red cases come first

The queue of version 2.0 was sorted by the expected loss alone. A payment of €4,000 with a probability of 4% stood above one of €100 with 99%, and more than half of the first 20 cases of a day were genuine.

The study compared four orders, here with time for 20 reviews a day:

| Order | Frauds found a day | Money saved a day |
| --- | ---: | ---: |
| The highest risk first | 19.0 | €1,749 |
| The level first, then the expected loss | 18.0 | €2,453 |
| The largest expected loss first | 8.6 | €3,172 |
| The newest first | 8.1 | €1,128 |

The second one is the default in both apps. Nine of ten reviews then stop a theft, and the money is 77% of the most that an order reached. With 100 reviews a day the first three differ by less than 2% ([chart](interpretation.md#which-case-comes-first)). The price is a case just below 50% with a large amount, which waits behind every red one. Sorting by loss is one click away, and the browser remembers it.

### Unusual is a label, and no part of the score

The scorecard knows the fraud of its training. Something new can only stand out by being rare.

| Option | For | Against |
| --- | --- | --- |
| Add the rarity to the score | one number | The score would stop being a probability, and nine of ten rare payments are genuine |
| A limit for each detail | easy to explain | It misses rare combinations. In a trial, 7% of the labels of such a method, ECOD [[30](#references)], were fraud, and 10% of those of the forest |
| An isolation forest and a label of its own | It sees combinations, and learns what two weeks had in common in 8 seconds | It depends on random numbers |

Random numbers were the difficulty. With the 100 trees that the authors of the method use [[31](#references)], two forests share 60% of their labels. With 1,000 trees they share 88%, and the file still has only 0.7 MB. The forest learns again after each day, because habits change. A case keeps the first label that it got, so it does not change while somebody works on it.

The first label therefore has to be right, and a new system made that difficult. Its history of six weeks arrives within two minutes, and the first forest learns from the beginning of it, when every card is new. At six simulated banks a forest of the first two weeks gave the label to 7.7% of the payments six weeks later, and it found 42% of those that the newest forest labels. So a forest judges the payments of its own 14 days and of the two days after them. Alerts from later days wait for the next forest, which takes a minute or two.

### A what-if moves what depends on it

The amount of a payment is also in two other details, the multiple of the usual amount and the sum of the day. Time, speed and the number of payments in the last hour hang together as well.

| Option | For | Against |
| --- | --- | --- |
| Change the chosen detail only | simple | The scorecard would judge payments that cannot exist, such as €50 on a day with €20 in total |
| Learn from payments which values go together | no rules to write | One more model with errors of its own |
| Rules | Each can be read and tested | Somebody has to write all 19 |

The rules follow from the way the features are computed. Of the two million payments in the study, one broke a rule. If two changes contradict each other, the page says which ones, and offers to repair it.

### No range stands beside the score

The scorecard is the mean of eight versions, so each payment has eight scores. "48 to 63%" would look like the error of the score.

| Option | For | Against |
| --- | --- | --- |
| The range of the eight | People know the form | In a trial it contained the score of the second model in 29 of 100 alerts. A reader would expect far more |
| A vote: how many of the eight say the same level | Closed alerts tell how often such a vote was right | For a medium score it says nothing |

The page shows the vote, together with the number of closed alerts that had the same one and how many of them were fraud. Other opinions on the page come with such a count as well.

### Practice measures whether the page helps

Three published tests found no better decisions with reasons beside a score ([the table](interpretation.md#what-is-known-about-explanations)). Whether this page helps has to be measured.

So the page Practice shows closed cases in three forms: the facts, the facts with the score, or both with the reasons. Each answer is stored with its form, its time and the truth. The price is patience. To see whether wrong decisions fall from 10% to 7% takes about 1,350 cases for each form.

### Nobody switches on a rule from the page

An analyst can design a rule and test it on all stored payments within a second. The obvious next button would send it to the stream.

| Option | For | Against |
| --- | --- | --- |
| A rule works at once | no waiting | Of 40 rules that the search suggested, 3 were worth their additional reviews, 31 would have cost more than they saved, and 6 found nothing new |
| A rule is a proposal | Somebody else reads it, and it becomes code with a test, like every other change | hours or days in place of a click |

"Propose this rule" stores it with its test and its author, and the team sees it in a list.

## The streams

### The payments are a Delta table that DuckDB reads

Delta Lake stores the scored payments as Parquet files, with a log that says which of them count. DuckDB queries these files. A database file of DuckDB could do both jobs, and it is faster: a sum over 1.39 million payments takes 1 ms from such a file and 10 ms from the Delta table.

The choice depends on who uses the payments at the same time. `archive_scores` adds new ones every five seconds, and the other services read from containers of their own. For its database file, DuckDB describes two modes. In one, "one process can both read and write to the database". In the other, several processes can read and none can write [[32](#references)]. In a test with version 2.0.1, a second process could not even read while the first one had the file open for writing.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/one-writer-dark.svg">
  <img alt="Two ways to store the payments. In a database file of DuckDB, archive_scores holds the only file open for writing, and the monitoring, the case analysis, the Case desk and the dashboard cannot open it. In a Delta table it adds a file and a line in a log, and the four read the last complete version." src="images/diagrams/one-writer-light.svg">
</picture>

The same page names two ways around this, a server mode and the format DuckLake with its catalog in PostgreSQL. Both would work here. With a Delta table a reader only opens files, and the stream commits its position in Kafka together with them, so no payment is stored twice after a crash. Old days go by deleting their folder, and other tools can read the files as well.

### The other choices

These decisions of version 2.0 are explained in [Architecture](architecture.md).

| Decision | Alternative | Reason |
| --- | --- | --- |
| One service with five streams | a container per stream | They share one image and one engine. The streams still restart alone |
| A scorecard in a JSON file | a model registry and a model server | One small file, versioned in Git with the code that reads it |
| Profiles in the stream's state | a feature store or Redis | The profile commits with the position in Kafka, so both always agree |
| Delta Lake with DuckDB | a data warehouse | Both run inside the containers, and the files stay readable for other tools |
| A rule for bots | a graph model | Four cards on one device is a pattern that an analyst can check by eye |
| Kafka in the middle | one large pipeline | Each stream can stop, restart and catch up without the others |

## References

1. M. Nygard, ["Documenting Architecture Decisions"](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions), 2011.
2. R. Müller, M. Abdelaal, D. Stjelja, ["Open-Source Drift Detection Tools in Action: Insights from Two Use Cases"](https://arxiv.org/abs/2404.18673), 2024.
3. Seldon Technologies, [license of Alibi Detect](https://github.com/SeldonIO/alibi-detect/blob/master/LICENSE), Business Source License 1.1.
4. NannyML, ["Choosing Univariate Drift Detection Methods"](https://nannyml.readthedocs.io/en/stable/how_it_works/univariate_drift_comparison.html).
5. P. Massart, ["The Tight Constant in the Dvoretzky-Kiefer-Wolfowitz Inequality"](https://doi.org/10.1214/aop/1176990746), The Annals of Probability 18(3), 1990.
6. R. Ewaschuk, ["Monitoring Distributed Systems"](https://sre.google/sre-book/monitoring-distributed-systems/), in *Site Reliability Engineering*, edited by B. Beyer, C. Jones, J. Petoff and N. R. Murphy, O'Reilly, 2016.
7. S. Shankar, L. Fawaz, K. Gyllstrom, A. G. Parameswaran, ["Moving Fast With Broken Data"](https://arxiv.org/abs/2303.06094), 2023.
8. Streamlit, ["Basic concepts"](https://docs.streamlit.io/get-started/fundamentals/main-concepts).
9. Preact, ["No-Build Workflows"](https://preactjs.com/guide/v10/no-build-workflows/).
10. P. Bullemer, D. V. Reising, J. Laberge, "Why Gray Backgrounds for DCS Operating Displays?", ASM Consortium.
11. B. Shneiderman, "The Eyes Have It: A Task by Data Type Taxonomy for Information Visualizations", IEEE Symposium on Visual Languages, 1996.
12. R. Fielding, M. Nottingham, J. Reschke, ["HTTP Semantics"](https://www.rfc-editor.org/rfc/rfc9110.html#name-if-none-match), RFC 9110, section 13.1.2, 2022.
13. L. Weichselbaum, ["Protect your resources from web attacks with Fetch Metadata"](https://web.dev/articles/fetch-metadata), web.dev.
14. W3C, ["Web Content Accessibility Guidelines (WCAG) 2.2"](https://www.w3.org/TR/WCAG22/), Recommendation of 12 December 2024.
15. Red Hat, [YAML Language Server](https://github.com/redhat-developer/yaml-language-server).
16. Stripe, ["Risk evaluation"](https://docs.stripe.com/radar/risk-evaluation), documentation of Radar.
17. National Eye Institute, ["Color Blindness"](https://www.nei.nih.gov/learn-about-eye-health/eye-conditions-and-diseases/color-blindness), 2025.
18. G. M. Machado, M. M. Oliveira, L. A. F. Fernandes, ["A Physiologically-based Model for Simulation of Color Vision Deficiency"](https://www.inf.ufrgs.br/~oliveira/pubs_files/CVD_Simulation/CVD_Simulation.html), IEEE Transactions on Visualization and Computer Graphics 15(6), 2009.
19. B. Ottosson, ["A perceptual color space for image processing"](https://bottosson.github.io/posts/oklab/), 2020.
20. R. Proto, G. Recchia, S. Dryhurst, A. L. J. Freeman, ["Do colored cells in risk matrices affect decision-making and risk perception? Insights from randomized controlled studies"](https://doi.org/10.1111/risa.14091), Risk Analysis 43(10), 2023.
21. C. Molnar, ["Shapley Values"](https://christophm.github.io/interpretable-ml-book/shapley.html), in *Interpretable Machine Learning*.
22. L. S. Shapley, ["A Value for N-Person Games"](https://doi.org/10.7249/P0295), RAND, 1952.
23. S. M. Lundberg, S.-I. Lee, ["A Unified Approach to Interpreting Model Predictions"](https://arxiv.org/abs/1705.07874), 2017.
24. SHAP, [`TreeExplainer`](https://shap.readthedocs.io/en/latest/generated/shap.TreeExplainer.html).
25. D. Collaris, Y. Liang, M. C. Willemsen, A. Chatzimparmpas, J. J. van Wijk, ["Evaluating the utility of feature importance visualizations in SHAP"](https://doi.org/10.1177/14738716261434842), Information Visualization, 2026.
26. S. L. Franconeri, L. M. Padilla, P. Shah, J. M. Zacks, J. Hullman, ["The Science of Visual Data Communication: What Works"](https://doi.org/10.1177/15291006211051956), Psychological Science in the Public Interest 22(3), 2021.
27. Y. Zhang and others, ["Detection, Attribution, Narration: An End-to-End Pipeline for Explainable Money Mule Identification"](https://arxiv.org/abs/2607.17586), 2026, section 2.2.
28. U. Hoffrage, S. Lindsey, R. Hertwig, G. Gigerenzer, ["Communicating Statistical Information"](https://doi.org/10.1126/science.290.5500.2261), Science 290, 2000.
29. E. A. Akl and others, ["Using alternative statistical formats for presenting risks and risk reductions"](https://doi.org/10.1002/14651858.CD006776.pub2), Cochrane Database of Systematic Reviews, 2011.
30. Z. Li, Y. Zhao, X. Hu, N. Botta, C. Ionescu, G. H. Chen, ["ECOD: Unsupervised Outlier Detection Using Empirical Cumulative Distribution Functions"](https://arxiv.org/abs/2201.00382), IEEE Transactions on Knowledge and Data Engineering 35(12), 2023.
31. F. T. Liu, K. M. Ting, Z.-H. Zhou, ["Isolation-Based Anomaly Detection"](https://doi.org/10.1145/2133360.2133363), ACM Transactions on Knowledge Discovery from Data 6(1), 2012.
32. DuckDB, ["Concurrency"](https://duckdb.org/docs/2.0/connect/concurrency.html), documentation of version 2.0.
