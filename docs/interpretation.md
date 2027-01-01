# From a score to a decision

The scorecard gives every payment a probability of fraud. Whoever has to decide about one of them has more questions: which case comes first, what speaks for fraud and what against it, what another value would do to the score, and how such cases ended. The Case desk answers them on one page per payment.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/screenshots/desk-case-dark.png">
  <img alt="A case in the Case desk. On the left the open cases, the red ones first. On the right a payment of €1,224 with a score of 82%, the answers of five other checks, and the reasons as red and green bars from one line." src="images/screenshots/desk-case-light.png">
</picture>

In the picture, a card that usually pays €67 bought clothing for €1,224 in a country where it had never paid. The score is 82%. The row below it says how rare such a payment is, and what other models and old cases say. The bars show what led to the score, and the list beside them names what to check first.

`make up` starts the pages at http://127.0.0.1:8503, and [Work a case](tutorials/work-a-case.md) leads through them in a quarter of an hour. This article has the research behind each part, and what the part was worth in a study with six simulated banks (`make bench-cases`).

| Question | Answer on the page | Made with | Result of the study |
| --- | --- | --- | --- |
| [Which case comes first?](#which-case-comes-first) | Red cases, and the largest loss first inside a color | The score and the amount | With 20 reviews a day, it saves 40% more money than the order by risk and finds 5% fewer frauds |
| [Why this score?](#why-this-score) | Percentage points for 17 details and six themes | Exact Shapley values of the scorecard | They add up to the score |
| [Is it unusual?](#unusual-is-another-question) | A label and the rare values | An isolation forest | One of ten labeled payments is fraud |
| [Do other models agree?](#second-opinions) | One line for a second model, one for eight versions of the scorecard | CatBoost, and the parts of the scorecard | A medium score was fraud in 77 of 100 alerts if the second model said high, and in 8 if it said low |
| [What would change the score?](#what-would-change-the-score) | The smallest changes, and five ways to ask "what if" | The scorecard, asked again | 92% of the alerts reach the next level with one change |
| [How did such cases end?](#cases-like-this-one) | The 20 closest closed cases | Distances between the reasons | A worse estimate than the score, so the page shows them as examples |
| [What kind of fraud is it?](#kinds-of-fraud-and-rules) | Six patterns, and rules to test | k-means and a search for rules | The patterns are stable. Few of the suggested rules pay |

## What is known about explanations

Reasons beside a score look useful. Three controlled tests with fraud analysts compared decisions with and without them, and none found a significant difference:

| Test | Who decided | Result |
| --- | --- | --- |
| Jesus and others, 2021 [[1](#references)] | 3 analysts, 1,300 payments, half of them fraud | With the facts alone, 62.0% of the decisions were right, after 60 seconds each. With the score it was 51.0%, after 45 seconds. Reasons from three methods brought it to 56.5 to 59.7%, which is within chance |
| Amarasinghe and others, 2024 [[2](#references)] | The same 3 analysts, 500 payments per version, 15% of them fraud | With the score, a decision took 51 seconds in place of 79, at a similar loss of money. Reasons did no better than the score alone, and no better than random reasons |
| Oliveira e Silva and others, 2026 [[3](#references)] | 37 people, 5 of them fraud analysts, 3,735 decisions | None of eight kinds of Shapley values changed the share of right decisions. Several of them made people more confident |

The tests are small, and all of them come from one vendor of fraud software and its partners. Other fields give the same answer: over 106 experiments, explanations made no significant difference to what people and a model achieved together [[4](#references)].

Other experiments say what helps and what does harm. The Case desk follows them:

| What was found | What the Case desk does |
| --- | --- |
| With a score, decisions took a third less time at a similar loss [[2](#references)] | The level and the score are at the top of each case |
| Reasons raised the confidence of people, and the share of right decisions stayed the same [[3](#references)] | What a model says comes with the number of closed alerts behind it, such as "187 of 271 alerts with such a vote were reported as fraud" |
| Five experts for insurance fraud trusted reasons that contradicted each other, and took them for causes [[5](#references)] | There is one list of reasons, from the model that decides. Its texts say "raises the score" |
| 91% of the people in an experiment read a bar as a forecast of how the score would rise or fall, and it is none [[6](#references)] | A line below the bars says what they mean. "What if" computes the score of a changed payment |
| A sentence about what was unusual helped people to notice the large mistakes of a model [[7](#references)] | "Unusual" is a label of its own, with the rare values in words |
| With a second opinion on every decision, people rejected right advice more often, and did not decide better [[8](#references)] | The second model has one line. Its reasons open on request |
| Examples convinced people even when the advice was wrong [[9](#references)] | Among the similar cases is one that ended the other way |
| Eight fraud experts corrected a rule in about 50 seconds in place of 4 to 5 minutes when a program suggested changes, and their rules made fewer errors [[10](#references)] | Rules are suggested, and the analyst tests and changes them |

Whether this page helps the analysts of a bank has to be tested with them, and the page Practice does it. It shows closed cases with the facts only, with the score, or with its reasons as well. It tells at once how the case ended, and counts how often its user was right with each of the three. Nobody gets the same case twice, because its end is known after the first time.

## Which case comes first

The list begins with the red cases. Inside each color the largest expected loss comes first, which is the score times the amount and the fee. Three other orders are one click away: highest risk, largest expected loss, newest.

People who review posts on social networks work with such orders. LinkedIn replaced a fixed one with a score that is updated while a post waits, and now catches bad posts in about 60% less time [[11](#references)]. Meta ranks by "virality, severity of harm and likelihood of violation" [[12](#references)].

The study measured what an order is worth. At six banks, 167 alerts come in on an average day, and 61 of them are fraud. Each evening an analyst decides the first cases of the list. A case leaves the list with this decision, with a report of the cardholder, or after a week.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/orders-dark.svg">
  <img alt="Frauds stopped and money saved per day for four orders and 20, 60 or 100 reviews a day. By the largest loss the most money is saved and the fewest frauds are found. By the level, both are close to the best." src="images/charts/orders-light.svg">
</picture>

With time for 20 reviews, the order by risk finds 19.0 frauds a day and saves €1,749. The order by loss finds 8.6 and saves €3,172. The order of the app lies between them, with 18.0 frauds and €2,453. With 100 reviews a day the three differ by less than 2% of the money.

The default has a price: a case with 49% and a large amount waits behind every red one. A team that wants to save the most money sorts by loss. Both apps remember the choice.

## Why this score

The scorecard is a sum of points, so its reasons are the calculation itself. [risk.py](../fraud_prevention_pipeline/risk.py) turns the points into percentage points with exact Shapley values, "the average marginal contribution of a feature value across all possible coalitions" [[13](#references)]. [Decisions](decisions.md#a-reason-is-worth-percentage-points) compares this with four other ways. They start at the score of an average payment, 0.002%, and add up to the score of this one.

Three views show the same numbers:

1. By detail. Each detail is a sentence, such as "First payment in this country". A click opens what is known about it: how common the value is among frauds and among other payments, and how many of 10,000 such payments were reported as fraud. These are two counts and no ratio, because people take relative figures for larger than they are [[14](#references)].
2. By theme. The 17 details belong to six themes: amount, pace, place, shop and goods, device and channel, time and history. Jullum and others recommend such groups, because related details share their effect, and each of them looks weak alone [[15](#references)].
3. Step by step. The themes come one after the other, and the score moves from step to step. It suits a conversation with a colleague.

Seven to ten details have a bar, among them the two strongest ones that speak for the cardholder. The others share one bar.

Some details say more together than alone. The scorecard has eight tables for such pairs. If one of them moves the score by half a point, a line below the bars names it.

Beside the reasons stand up to four checks, such as "Ask if the cardholder has a new phone or computer". A reason tells what a model made of a value. Whether that makes sense is left to the reader, as Ghassemi and others point out [[16](#references)]. The checks name somebody to ask or something to look at. They are fixed texts, so the same reason always leads to the same check.

## Unusual is another question

The scorecard knows the fraud of its training. A new kind of theft can only stand out by being rare, so a second model looks at how rare a payment is, and at nothing else. An isolation forest splits the payments at random until each of them is alone. A payment that is alone after few splits is unusual [[17](#references)]. After each day of the bank, `learn_usual` fits 1,000 trees on 100,000 payments of the last 14 days. The rarest 0.5% get the label.

Rare is not fraudulent. The study looked at the two million payments in the week after such a training:

| Level of the score | Payments | With the label | Fraud among these | Fraud among the others |
| --- | ---: | ---: | ---: | ---: |
| Low | 2,015,175 | 9,040 | 0.45% | 0.03% |
| Medium | 3,045 | 375 | 26% | 23% |
| High | 2,104 | 899 | 95% | 96% |

If the score is medium or high, the label says nothing more about fraud. If it is low, an unusual payment is fraud 15 times as often as another one, and still 219 of 220 are genuine. Of 753 frauds without an alert, 30 had the label.

Two consequences follow for the page. The label never changes a score and never raises an alert. And it has its own words, because "98%" and "unusual" answer two questions:

| Score | With the label | Without it |
| --- | --- | --- |
| High | Looks like known fraud, and it is unusual. | Looks like known fraud. It is not flagged as unusual. |
| Medium | Has some signs of fraud, and it is unusual. | Has some signs of fraud. It is not flagged as unusual. |
| Low | Unusual, and unlike known fraud. The score has seen few such payments. | Little speaks for fraud, and it is not flagged as unusual. |

The new Payment Services Regulation of the European Union draws the same line: "the fact that a payment order is unusual shall not by itself constitute objectively justified reasons to suspect fraud" [[18](#references)].

The label has reasons as well. Each detail gets its usual value, one at a time, and the forest judges again. A detail is named if this brings the payment a quarter of the way back to the limit, and if at most one payment in 20 has such a value. If none is, the page says that the combination is rare.

The authors of the method use 100 trees. Two forests with other random numbers then share 60% of their labels, which would make the label a matter of luck. With 1,000 trees they share 88%.

The days of the forest matter as well. In the first two weeks of a stream every card is new. A forest of these weeks would give the label to 7.7% of the payments six weeks later, so each forest judges only its own 14 days and the two after them.

## Second opinions

Two checks ask whether another model would say the same. "Models differ" in the list shows the cases where the first one says no.

The second model is made of boosted trees, trained with CatBoost [[19](#references)] on the payments of the scorecard. Both are equally good. On two weeks that neither had seen, the average precision of the trees was 0.807 and that of the scorecard 0.802. But models of equal quality can disagree about many single cases [[20](#references)], and where they do is worth knowing:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/second-opinion-dark.svg">
  <img alt="Share of fraud among the alerts of each level, by what the second model says. A medium score was fraud in 77% of the alerts if the second model says high, and in 8% if it says low." src="images/charts/second-opinion-light.svg">
</picture>

A medium score is the hardest to decide: 26 of 100 such alerts are fraud. The second model splits them into a group with 77 of 100 and one with 8 of 100. A high score that the second model doubts was still fraud in 69 of 100 alerts, so the doubt is a reason to look twice and no reason to close the case.

The eight versions are the parts of the scorecard. Its points are the mean of eight models, each fitted on another sample of the payments [[21](#references)]. If all eight say high, 97 of 100 alerts were fraud, and if at most five do, 74 of 100. For medium scores the vote has no such meaning. The share is 26, 25 and 27 of 100, however the versions vote. The page therefore shows the vote together with the closed alerts that had the same one.

The spread of the eight is no range of error. On the alerts of the test it contained the answer of the second model in 29 of 100 cases, and both models are equally good.

[CatBoost's tools](catboost.md) has more about the second model, and what its library offers to look inside.

## What would change the score

"What would change it" names the smallest changes that bring the payment to the next level. Wachter and others proposed such counterfactuals as explanations that need no look inside the model [[22](#references)]. The Case desk follows four later ideas:

- Several different answers give the reader a choice [[23](#references)]. The page shows up to three, and no two of them change the same details.
- People rated answers with two or three changed details much better than those with a single one [[24](#references)]. An answer on the page changes one or two, and the tool below it up to three.
- For an additive model the best answer can be computed exactly [[25](#references)]. Here all pairs of changes are tried.
- A change is small if few payments lie between the old and the new value [[26](#references)].

A suggestion has to be a payment that can exist. The details depend on each other: another amount is another multiple of the usual amount and another sum of the day, and a payment ten minutes after the last one is not the only one in the hour. [whatif.py](../fraud_prevention_pipeline/whatif.py) has 19 such rules, and details that depend on a changed one move along. Of the two million payments in the study, one broke a rule.

Two more conditions remove weak answers. At least six of the eight versions have to agree with the new level. And the isolation forest must not call the changed payment unusual, unless the real one is at least as rare, an idea from the method FACE [[27](#references)].

Of 600 alerts in the study, 549 reach the next level with one change, 44 need two, and for 7 there is no believable answer. The page then says that the level is firm.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/screenshots/desk-whatif-dark.png">
  <img alt="The part What if of a case, with the map of two details. The rows are the four channels, and the columns the time that the card has known the country. The score is 82% for a swipe in a new country, 18% for a swipe after six hours, and at most 5% with the chip." src="images/screenshots/desk-whatif-light.png">
</picture>

"What if" has five tools, and nothing in them changes the case:

| Tool | It shows |
| --- | --- |
| One detail | The score for every value of one detail, as a curve [[28](#references)]. The steps are exact, because the edges of the tables are known |
| Several details | A changed payment beside the real one, and what each change adds |
| Smallest changes | The answers for another level, with details that must stay as they are |
| How firm | Which of the 17 details can change the level alone, and which cannot. The second kind becomes an "even if" sentence [[29](#references)] |
| Two at once | A map of the score for two details |

An answer takes 5 to 24 milliseconds, because the scorecard is a table in the memory of the app.

The answers describe the score. They do not say that fraud becomes less likely if somebody waits a week. And they belong inside the bank, because a thief could use them as well. The European Data Protection Supervisor quotes this warning: "Attackers can simply use counterfactual explanations to optimize their attack path" [[30](#references)].

## What happened around the payment

An interview study with experts of banks describes how one of them works: "he observes past transactions of the customer to see if they have familiarity with this current behavior", and then those after the alert [[31](#references)]. "Card and connections" shows both on one time axis, with the country and the amount of each payment.

Below it are the other payments that share something with this one. In one simulated bank, 29 of 100 reported frauds shared their device with other cards. Other alerts at the same shop on the same day can mean that thieves test cards there [[32](#references)]. Payments of the same amount at the same shop were tried as a third link. They said nothing about fraud, so the page leaves them out.

[DuckDB](decisions.md#the-payments-are-a-delta-table-that-duckdb-reads) answers each of these questions from the Delta table, in 30 to 50 milliseconds among 1.4 million payments.

## Cases like this one

Two cases are similar if they got their score for the same reasons. `find_similar` compares the points of the 17 details, and takes the 20 closest closed alerts of other cards.

Weerts and others tried this on several data sets, one of them with the fraud of a large bank. It took about 20 neighbors until these said more about a case than the score of the model [[33](#references)]. In the study here they did not. The mean squared error of the share of fraud among 20 neighbors was 0.099, and that of the score 0.080. As an estimate they add nothing, because the score is calibrated.

As examples they still have a use. An analyst can read what happened in a case that looked the same, and how the bank learned about it. The page shows the five closest, where each of them differs, and the closest one that ended the other way.

The count still has a meaning. With no fraud among the 20 cases, 3 of 100 alerts were fraud, with 1 to 9 it was 25, with 10 to 14 it was 89, and with more 97.

## Kinds of fraud, and rules

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/screenshots/desk-patterns-dark.png">
  <img alt="The page Patterns. Six groups of reported fraud with their number of payments and their trend, and one of them opened with what sets it apart." src="images/screenshots/desk-patterns-light.png">
</picture>

Each day, `find_patterns` sorts the reported fraud of the last four weeks into six groups with k-means [[34](#references)]. Their names come from their median payment, such as "Many tiny payments in a new country". A group shows what sets it apart, how it grows or shrinks, and how many of its payments had an alert. It also counts the closed alerts that resemble it, and how many of them were fraud.

Such groups can be an accident of the method. Groups found with one half of the cards and groups found with the other half put the payments together in nearly the same way: the adjusted Rand index, which is 1 for equal groups and 0 for chance [[35](#references)], was 0.75 to 0.90. They are not the schemes of the thieves, though. Compared with those of the simulator, the index is 0.15. So the page speaks of payments that look alike.

An analyst can also write a rule, with up to four conditions, and see within a second what it would have caught among the stored payments that are at least a week old: fraud, false alarms, money, and payments without an alert. The page suggests rules to start from. They come from a search like that of CN2 [[36](#references)] on the first half of the days, and their numbers come from the second half. A rule that no longer worked there says so and stands last.

Of 40 suggested rules at six banks, 3 were worth their additional reviews in the week after. The others found what had an alert already, or cost more than they saved. As long as fraud stays as it was in the training, the scorecard sees what a rule on the same details would see. Rules are meant for the weeks between a new kind of fraud and the next scorecard, and the study did not measure that case.

## How the model works

Two pages are about all payments. "The model" is for analysts, and "Specialists" for the owners of the model.

| View | Question |
| --- | --- |
| What each theme weighs | Which parts of a payment move the scores the most? |
| What the levels mean | Of 100 closed alerts with this level, how many were fraud? With the range of Wilson [[37](#references)] |
| What a value does | How much does each value of a detail raise or lower the risk, and how many payments have it? |
| Rules of thumb | Which short rules are usually right about a high score? They follow the idea of anchors [[38](#references)] |
| Scope and limits | What is the score for, and what can it not see? The form is that of a model card [[39](#references)] |
| What counts | Do seven different measures of importance agree? |
| Alert by alert | Which details raised or lowered the score of each of the last alerts, and does a high value do the same everywhere? |
| How good it is | Are the scores right, where do the two models disagree, and did a detail drift? |
| Training data | Which labels were wrong, and how were they found? |
| Where it comes from | Which pipeline makes each view, and which ideas were tried and left out? |

The rules of thumb were right about 88% of the payments that they covered in the week after, and they covered half of the high scores. Thieves change their ways, and then a rule can stop holding. So `describe_model` finds the rules in the first two of the last four weeks and tries them on the other two. It leaves out those that are right only half of the time or less, and the page says how many there were.

Seven measures of importance stand side by side, because they answer different questions [[40](#references)]. Their lists agree with a mean rank correlation of 0.63. The two least alike reach 0.03 to 0.33, depending on the bank. So the choice of the measure would decide what looks important. Two details have about the same place in all seven lists at every bank: the channel, and the days that the card has known the device.

## Where the answers come from

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/diagrams/case-analysis-dark.svg">
  <img alt="Four pipelines read the payments from the Delta table and the alerts and reports from PostgreSQL. They write forests, cases and facts. The Case desk reads these tables and computes the reasons and the what-ifs itself." src="images/diagrams/case-analysis-light.svg">
</picture>

The score and its reasons come with the alert. The Case desk computes them itself, with the modules that the stream uses. It also computes the what-ifs, with a module that only the study shares. Everything that needs another model or many payments comes from the service `case-analysis`, a third MageML service with four pipelines. They start every minute and stop at once if there is nothing to do:

| Pipeline | When | What it writes | Seconds |
| --- | --- | --- | ---: |
| `learn_usual` | After each day of the bank | The isolation forest, how common each value is, and the most unusual payments without an alert | 8 |
| `find_patterns` | After each day | The patterns with their closed alerts, and the suggested rules | 3 |
| `explain_cases` | When an alert waits | For each alert: the label, the two opinions, the similar cases, the pattern | 6 |
| `describe_model` | After each day | How the closed alerts ended, importance, effects and rules of thumb | 24 |

If this service stops, the Case desk goes on with the queue, the scores, the reasons, the what-ifs and the decisions. [Components](components.md#the-case-analysis) has the details, and [Decisions](decisions.md#the-case-desk) the reasons for this design.

## What it cannot do

- Nobody has tested it with analysts of a bank. The study measures numbers of a simulation. To see whether wrong decisions fall from 10% to 7% takes about 1,350 cases for each version of the page (two groups, 80% power).
- The reasons describe the score. If the scorecard has learned something wrong, they show it faithfully and with the same confidence.
- Shares of closed alerts lie below the truth. One victim in six never calls, and a quarter of the fraud is reported later than a week after the payment or never.
- The label "unusual" can miss a wave of similar thefts. Many payments that look alike are no longer rare, and the forest learns them with the next day.
- There is no sign-in. The pages can be opened from the same computer only. A bank would add roles, and a log of who opened which case.

## Look into it yourself

The list of cases and each of them are JSON:

```bash
curl -s http://127.0.0.1:8503/api/queue | python3 -m json.tool | head -40
```

What the pipelines found is in the schema `analysis` of PostgreSQL. This lists the open cases on which the second model differs the most:

```bash
docker compose exec postgres psql -U fraud -c "
  SELECT payment_id, round(q.fraud_probability::numeric, 3) AS scorecard,
         round((c.second_opinion ->> 'probability')::numeric, 3) AS second_model,
         c.unusual ->> 'label' AS unusual, c.similar_cases ->> 'fraud' AS fraud_of_20
  FROM review_queue AS q JOIN analysis.cases AS c USING (payment_id)
  WHERE q.is_open
  ORDER BY abs(q.fraud_probability - (c.second_opinion ->> 'probability')::float8) DESC LIMIT 10"
```

The service has the API of every MageML service. This explains the waiting alerts at once:

```bash
curl -X POST -H "Authorization: Bearer local-only" \
  "http://127.0.0.1:8092/v1/pipelines/explain_cases/runs?wait=60"
```

## References

1. S. Jesus, C. Belém, V. Balayan, J. Bento, P. Saleiro, P. Bizarro, J. Gama, ["How can I choose an explainer? An Application-grounded Evaluation of Post-hoc Explanations"](https://doi.org/10.1145/3442188.3445941), FAccT, 2021.
2. K. Amarasinghe, K. T. Rodolfa, S. Jesus, V. Chen, V. Balayan, P. Saleiro, P. Bizarro, A. Talwalkar, R. Ghani, ["On the Importance of Application-Grounded Experimental Design for Evaluating Explainable ML Methods"](https://doi.org/10.1609/aaai.v38i19.30082), AAAI, 2024.
3. I. Oliveira e Silva, S. Jesus, I. Perez, R. P. Ribeiro, C. Soares, H. Ferreira, P. Bizarro, ["Rethinking XAI Evaluation: A Human-Centered Audit of Shapley Benchmarks in Tabular Risk Settings"](https://arxiv.org/abs/2604.22662), 2026.
4. M. Vaccaro, A. Almaatouq, T. Malone, ["When combinations of humans and AI are useful: A systematic review and meta-analysis"](https://doi.org/10.1038/s41562-024-02024-1), Nature Human Behaviour 8(12), 2024.
5. D. Collaris, L. M. Vink, J. J. van Wijk, ["Instance-Level Explanations for Fraud Detection: A Case Study"](https://arxiv.org/abs/1806.07129), ICML Workshop on Human Interpretability in Machine Learning, 2018.
6. D. Collaris, Y. Liang, M. C. Willemsen, A. Chatzimparmpas, J. J. van Wijk, ["Evaluating the utility of feature importance visualizations in SHAP"](https://doi.org/10.1177/14738716261434842), Information Visualization 25(3), 2026.
7. F. Poursabzi-Sangdeh, D. G. Goldstein, J. M. Hofman, J. Wortman Vaughan, H. Wallach, ["Manipulating and Measuring Model Interpretability"](https://doi.org/10.1145/3411764.3445315), CHI, 2021.
8. Z. Lu, D. Wang, M. Yin, ["Does More Advice Help? The Effects of Second Opinions in AI-Assisted Decision Making"](https://doi.org/10.1145/3653708), Proceedings of the ACM on Human-Computer Interaction 8 (CSCW1), 2024.
9. J. van der Waa, E. Nieuwburg, A. Cremers, M. Neerincx, ["Evaluating XAI: A comparison of rule-based and example-based explanations"](https://doi.org/10.1016/j.artint.2020.103404), Artificial Intelligence 291, 2021.
10. T. Milo, S. Novgorodov, W.-C. Tan, ["Interactive Rule Refinement for Fraud Detection"](https://doi.org/10.5441/002/edbt.2018.24), EDBT, 2018.
11. A. Chandak, R. Verma, ["Augmenting our content moderation efforts through machine learning and dynamic content prioritization"](https://engineering.linkedin.com/blog/2023/augmenting-our-content-moderation-efforts-through-machine-learni), LinkedIn, 2023.
12. J. King, K. Gotimer, ["How We Review Content"](https://about.fb.com/news/2020/08/how-we-review-content/), Meta, 2020.
13. C. Molnar, ["Shapley Values"](https://christophm.github.io/interpretable-ml-book/shapley.html), in *Interpretable Machine Learning*.
14. E. A. Akl and others, ["Using alternative statistical formats for presenting risks and risk reductions"](https://doi.org/10.1002/14651858.CD006776.pub2), Cochrane Database of Systematic Reviews, 2011.
15. M. Jullum, A. Redelmeier, K. Aas, ["groupShapley: Efficient prediction explanation with Shapley values for feature groups"](https://arxiv.org/abs/2106.12228), 2021.
16. M. Ghassemi, L. Oakden-Rayner, A. L. Beam, ["The false hope of current approaches to explainable artificial intelligence in health care"](https://doi.org/10.1016/S2589-7500%2821%2900208-9), The Lancet Digital Health 3(11), 2021.
17. F. T. Liu, K. M. Ting, Z.-H. Zhou, ["Isolation-Based Anomaly Detection"](https://doi.org/10.1145/2133360.2133363), ACM Transactions on Knowledge Discovery from Data 6(1), 2012.
18. European Parliament and Council, ["Regulation on payment services in the internal market"](https://data.consilium.europa.eu/doc/document/PE-73-2026-INIT/en/pdf), PE-CONS 73/26, article 68(4), 16 December 2026.
19. L. Prokhorenkova, G. Gusev, A. Vorobev, A. V. Dorogush, A. Gulin, ["CatBoost: unbiased boosting with categorical features"](https://arxiv.org/abs/1706.09516), NeurIPS, 2018.
20. C. T. Marx, F. P. Calmon, B. Ustun, ["Predictive Multiplicity in Classification"](https://arxiv.org/abs/1909.06677), ICML, 2020.
21. InterpretML, [`ExplainableBoostingClassifier`](https://interpret.ml/docs/python/api/ExplainableBoostingClassifier.html), parameter `outer_bags`.
22. S. Wachter, B. Mittelstadt, C. Russell, ["Counterfactual Explanations Without Opening the Black Box: Automated Decisions and the GDPR"](https://arxiv.org/abs/1711.00399), Harvard Journal of Law & Technology 31(2), 2018.
23. R. K. Mothilal, A. Sharma, C. Tan, ["Explaining Machine Learning Classifiers through Diverse Counterfactual Explanations"](https://doi.org/10.1145/3351095.3372850), FAT*, 2020.
24. M. T. Keane, E. M. Kenny, E. Delaney, B. Smyth, ["If Only We Had Better Counterfactual Explanations: Five Key Deficits to Rectify in the Evaluation of Counterfactual XAI Techniques"](https://arxiv.org/abs/2103.01035), IJCAI, 2021.
25. Z. J. Wang, J. Wortman Vaughan, R. Caruana, D. H. Chau, ["GAM Coach: Towards Interactive and User-centered Algorithmic Recourse"](https://arxiv.org/abs/2302.14165), CHI, 2023.
26. B. Ustun, A. Spangher, Y. Liu, ["Actionable Recourse in Linear Classification"](https://doi.org/10.1145/3287560.3287566), FAT*, 2019.
27. R. Poyiadzi, K. Sokol, R. Santos-Rodriguez, T. De Bie, P. Flach, ["FACE: Feasible and Actionable Counterfactual Explanations"](https://doi.org/10.1145/3375627.3375850), AIES, 2020.
28. P. Biecek, T. Burzykowski, ["Ceteris-paribus Profiles"](https://ema.drwhy.ai/ceterisParibus.html), in *Explanatory Model Analysis*, 2021.
29. E. M. Kenny, M. T. Keane, ["On Generating Plausible Counterfactual and Semi-Factual Explanations for Deep Learning"](https://arxiv.org/abs/2009.06399), AAAI, 2021.
30. European Data Protection Supervisor, ["Explainable Artificial Intelligence"](https://www.edps.europa.eu/system/files/2023-11/23-11-16_techdispatch_xai_en.pdf), TechDispatch 2/2023.
31. D. Cirqueira, D. Nedbal, M. Helfert, M. Bezbradica, ["Scenario-Based Requirements Elicitation for User-Centric Explainable AI: A Case in Fraud Detection"](https://doi.org/10.1007/978-3-030-57321-8_18), CD-MAKE, 2020.
32. Stripe, ["Card testing"](https://docs.stripe.com/disputes/prevention/card-testing).
33. H. J. P. Weerts, W. van Ipenburg, M. Pechenizkiy, ["Case-Based Reasoning for Assisting Domain Experts in Processing Fraud Alerts of Black-Box Machine Learning Models"](https://arxiv.org/abs/1907.03334), 2019.
34. S. P. Lloyd, ["Least Squares Quantization in PCM"](https://doi.org/10.1109/TIT.1982.1056489), IEEE Transactions on Information Theory 28(2), 1982.
35. L. Hubert, P. Arabie, ["Comparing Partitions"](https://doi.org/10.1007/BF01908075), Journal of Classification 2(1), 1985.
36. P. Clark, T. Niblett, ["The CN2 Induction Algorithm"](https://doi.org/10.1007/BF00116835), Machine Learning 3(4), 1989.
37. E. B. Wilson, ["Probable Inference, the Law of Succession, and Statistical Inference"](https://doi.org/10.1080/01621459.1927.10502953), Journal of the American Statistical Association 22(158), 1927.
38. M. T. Ribeiro, S. Singh, C. Guestrin, ["Anchors: High-Precision Model-Agnostic Explanations"](https://doi.org/10.1609/aaai.v32i1.11491), AAAI, 2018.
39. M. Mitchell and others, ["Model Cards for Model Reporting"](https://doi.org/10.1145/3287560.3287596), FAT*, 2019.
40. I. Covert, S. Lundberg, S.-I. Lee, ["Explaining by Removing: A Unified Framework for Model Explanation"](https://arxiv.org/abs/2011.14878), Journal of Machine Learning Research 22, 2021.
