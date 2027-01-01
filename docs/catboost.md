# What CatBoost can tell about a model

The Case desk asks a second model about every alert: 400 boosted trees, trained with CatBoost [[1](#references)] on the payments of the scorecard. CatBoost has more than a dozen tools to look inside such a model. This page says which question each one answers, what it costs, and why this project uses it or leaves it out.

`make tools` repeats every measurement in six minutes. [tools.py](../ml_and_experimentation/src/fraud_ml/tools.py) has the code, and [catboost.json](../ml_and_experimentation/reports/catboost.json) the results. The model has the 17 details of the scorecard, two of which are names. Times are medians with CatBoost 1.2.10 and four threads of an Apple M4 Pro. Where a test needs alerts, it takes the 2,308 of two weeks that the model had not seen.

## Which tool answers which question

| Question | Tool | One payment | 10,000 payments | In this project |
| --- | --- | ---: | ---: | --- |
| Why did a payment get its score? | `ShapValues` [[2](#references)] | 3.0 ms | 139 ms | The reasons of the second model, for every alert |
| Which details count together? | `ShapInteractionValues` | 85 ms | 4.3 s | Once a day, for 1,000 alerts |
| How sure is the model? | `virtual_ensembles_predict` [[3](#references)] | 0.1 ms | 1.3 ms | [Left out](#how-sure-is-a-score): its ranges are too narrow |
| What would the score be with another value? | `get_borders` [[4](#references)], then `predict_proba` | 0.03 ms per value | | Left out: a what-if is about the scorecard, because it decides |
| Which payments does it treat alike? | `calc_leaf_indexes` [[5](#references)] | 0.05 ms | 2.2 ms | [Left out](#similar-payments): the points of the scorecard do it as well |
| Which payments of the training pushed the score? | `get_object_importance` [[6](#references)] | 1.0 s | | [Left out](#wrong-labels): a subtraction finds as many wrong labels |
| Which details move the scores? | `PredictionValuesChange` [[7](#references)] | | 14 ms | Once a day |
| Which details make them right? | `LossFunctionChange` [[7](#references)] | | 86 ms | Once a day |
| The same, if details carry the same news | `SageValues` [[8](#references)] | | 0.3 s | Once a day |
| Which details share trees? | `Interaction` [[9](#references)] | | 1 ms | [Left out](#which-details-count-together): it forgets the names |
| What does each value of a detail do? | `calc_feature_statistics` [[10](#references)] | | 60 ms | Left out: the tables of the scorecard say it exactly |

`get_object_importance` judged 10,000 payments of the training here, and `calc_feature_statistics` one detail. The page about feature importance does not list `SageValues` and `ShapInteractionValues`, and version 1.2.10 has both.

## The reasons of one payment

```python
from catboost import Pool

rows = Pool(payments, cat_features=["category", "channel"])
values = model.get_feature_importance(rows, type="ShapValues")
reasons, base = values[:, :-1], values[:, -1]
```

Each detail gets a number, and the last column is the score of an average payment of the training. Their sum is the score of the payment in log-odds. For trees these values can be computed exactly [[11](#references)]. The largest error of a sum was 3 × 10⁻¹⁴ in the test, and [ask_second_opinion.py](../fraud_prevention_pipeline/transformers/ask_second_opinion.py) checks the sum for every alert.

A Shapley value compares the payment with one of which the detail is not known. CatBoost offers four ways to fill this gap, and they do not always name the same reason:

| Way | What stands for an unknown detail | One payment | The same first reason | In common among the first three |
| --- | --- | ---: | ---: | ---: |
| `Regular`, the default | Both sides of a split, weighted by the payments of the training on each side | 3.0 ms | | |
| `Exact` | The values of payments of the training | 5.8 ms | 85% | 92% |
| `Approximate` | As the default, and it follows only the path of the payment | 0.8 ms | 91% | 87% |
| `reference_data`, here with 200 genuine payments | The values of these payments | 12 ms | 74% | 89% |

The last two columns compare each way with the default, over all alerts. A model that was trained again with other random numbers names the same first reason for 96% of them. So the choice of the way changes the first reason more often than chance in the training does, and an app has to take one and keep it. Chen and others write that "the choice comes down to whether it is desirable to be true to the model or true to the data" [[12](#references)]. This project takes the default, because the values for pairs have the same definition.

`reference_data` tells what sets a payment apart from a group that you choose, such as the earlier payments of the card. Together with `model_output="Probability"` it gives reasons in parts of the probability. Its authors call this an approximation [[13](#references)]. The percentage points in the Case desk come from the scorecard and are [exact](decisions.md#a-reason-is-worth-percentage-points).

## Which details count together

`ShapInteractionValues` returns a square of all pairs for each payment. Half of a pair stands on each side of the diagonal, so its strength is twice the cell. 136 pairs for one payment are more than anybody reads. The Case desk shows the strongest pairs of 1,000 alerts on the page "For specialists".

The strongest one is the channel with the days that the card has known the device, because only online payments have a device. `Interaction` does not know this pair. It needs a millisecond and no payments, and it has two weaknesses:

- It adds up the values of leaves, however few payments end in them [[9](#references)].
- It leaves out every name that has splits of its own, without a warning. In this model 268 of 400 trees split on the channel or the kind of shop, and no pair in its list has one of them. In version 1.2.10, [`CalcFeatureInteraction`](https://github.com/catboost/catboost/blob/v1.2.10/catboost/libs/fstr/calc_fstr.cpp#L343) knows two kinds of splits only, those on numbers and those on statistics of the labels.

Three of its ten strongest pairs are among the ten strongest pairs of the alerts.

## Which details matter

`PredictionValuesChange` says what moves the scores. `LossFunctionChange` says what makes them right, and so does `SageValues`, which shares the credit between details with the same news. A detail that is high in the first list and low in the others moves many scores without making them better.

The Case desk shows these three beside four measures of its own. At six simulated banks the seven lists agree with a mean rank correlation of 0.63, which is too little to trust a single one.

## How sure is a score

A range beside a score would help an analyst, if it held the true probability most of the time. CatBoost makes one from a single model: it cuts ten shorter models out of the 400 trees, the virtual ensembles, and each of them gives an answer [[14](#references)].

Nobody knows the true probability of a real payment. So in this test the scorecard plays the truth. Each payment of the training becomes fraud with the probability that the scorecard gives it, and the trees learn from these labels.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/charts/ranges-dark.svg">
  <img alt="Ranges around the scores of 60 alerts, with the true probability as a line. Ten virtual ensembles give very short ranges, and most of them miss the line. Eight separate models give longer ones, and about half of them hold it." src="images/charts/ranges-light.svg">
</picture>

| Range from | Holds the true probability | Median width |
| --- | ---: | ---: |
| Ten virtual ensembles | 13% | 0.8 points |
| The same, trained with `posterior_sampling` | 10% | 0.6 points |
| Eight models, each trained on 85% of the cards | 48% | 3.4 points |

The authors expect this: "the quality of these estimates is inferior to ensembles of independent models" [[14](#references)]. Eight models come closer and still miss half of the time, because all of them learned from the same few frauds.

So the Case desk shows no range. It shows how the eight versions of the scorecard vote, together with the closed alerts that had the same vote.

## Wrong labels

The labels of the training start as reports of cardholders, and some are wrong. `get_object_importance` estimates how the error of other predictions would change without one payment of the training [[15](#references)]. Payments with a wrong label should do the most harm.

The simulation knows which labels are wrong. Among 35,651 payments that were reported or looked suspicious, 464 were frauds that nobody had reported, and 68 had been reported by mistake. Two lists rank the payments, and the table counts the wrong labels at their top:

| | First 20 | First 50 | First 100 | First 200 |
| --- | ---: | ---: | ---: | ---: |
| Frauds that nobody reported, by object importance | 20 | 49 | 87 | 147 |
| The same, by distance | 19 | 49 | 96 | 158 |
| Reports by mistake, by object importance | 0 | 0 | 0 | 0 |
| The same, by distance | 14 | 32 | 49 | 63 |

The distance is the difference between the label and the score of the model, which every training has at hand. The object importance took 35 seconds. The training of the scorecard therefore [reviews the payments](model-card.md) with the largest distance.

## Similar payments

Two payments that end in the same leaf of many trees look alike to the model. `calc_leaf_indexes` returns the leaves, and the share of common ones is a distance.

In the test, each alert of a week looks for its 20 closest among the closed alerts of other cards, and the share of fraud among them is an estimate of its probability. This is the squared error of such estimates, as the median of six simulated banks:

| Estimate from | Squared error |
| --- | ---: |
| The score of the scorecard, without neighbors | 0.075 |
| Neighbors by the Shapley values of the trees | 0.101 |
| Neighbors by the points of the scorecard | 0.104 |
| Neighbors by common leaves | 0.109 |

The three distances find about equally good neighbors, and none of them beats the score. [The study of the Case desk](interpretation.md#cases-like-this-one) looked at another week and found 0.080 for the score and 0.099 for the points of the scorecard. The Case desk takes the points of the scorecard, because the analyst sees the same points as reasons.

## Two choices before the training

Reasons are easier to read if the training prepares them.

`one_hot_max_size=64` gives each name its own splits. Without it, CatBoost turns a name such as the kind of shop into a number, made from the labels of earlier payments and combined with other details [[16](#references)]. Such a number belongs to several details at once, and so does its reason. `calc_feature_statistics` asks for the option as well [[10](#references)].

`monotone_constraints` forces a direction [[17](#references)]: a longer known device can only lower the risk. Then no analyst has to explain why it raised a score. Ten of the 17 details have a direction that an expert would sign:

| Forced | Average precision |
| --- | ---: |
| Nothing | 0.807 |
| All ten directions | 0.743 |
| Eight, without those for the shop and the device | 0.804 |

Two of the ten are wrong, and they do nearly all of the harm. Each of the others costs less than 0.005 alone.

- "The longer the card knows the shop, the safer." A shop that the card met ten minutes ago is far riskier than a new one, because the thief is still at work there. The scorecard gives it 3.5 points in log-odds, and a new shop 0.2.
- "The longer the card knows the device, the safer." A payment in a store has no device, and its risk lies between that of a new device and that of an old one. CatBoost treats a missing value as "less than all other values" [[18](#references)], so the direction makes it riskier than a new device. With `nan_mode="Max"` it would be safer than an old one, which is wrong as well.

It pays to force one direction at a time and to measure each. The second model has none, because its use is to see payments in another way than the scorecard.

## Traps

| What happens | Why | What helps |
| --- | --- | --- |
| `model_output="Probability"` changes nothing | Without `reference_data` the values stay in log-odds, and no warning says so | Give it payments to compare with |
| "Models with categorical features are not supported" | `PredictionDiff` and `plot_partial_dependence` read numbers only, and `plot_predictions` refuses names in other words | Subtract the Shapley values of two payments. For the curve of a detail, take `calc_feature_statistics` |
| A forced direction does not hold | CatBoost combines numbers with names into new details, to which the direction does not apply (issue 2272 [[19](#references)]) | `one_hot_max_size` |
| Python ends without an error message | `reference_data` with trees of the kind Depthwise or Lossguide (issue 2849 [[20](#references)]) | Symmetric trees, the default |
| `get_object_importance` fills the memory | It compares with every payment of the training (issue 865 [[21](#references)]) | A sample of the training that has all frauds |
| `Interaction` does not list a pair that you know | It leaves out names with splits of their own | `ShapInteractionValues` |
| The values of a pair look too small | Half of them stands on the other side of the diagonal | Double them |

## References

1. L. Prokhorenkova, G. Gusev, A. Vorobev, A. V. Dorogush, A. Gulin, ["CatBoost: unbiased boosting with categorical features"](https://arxiv.org/abs/1706.09516), NeurIPS, 2018.
2. CatBoost, ["ShapValues"](https://catboost.ai/docs/en/concepts/shap-values).
3. CatBoost, ["Uncertainty"](https://catboost.ai/docs/en/references/uncertainty).
4. CatBoost, [`get_borders`](https://catboost.ai/docs/en/concepts/python-reference_catboostclassifier_get_borders).
5. CatBoost, [`calc_leaf_indexes`](https://catboost.ai/docs/en/concepts/python-reference_catboostclassifier_calc_leaf_indexes).
6. CatBoost, ["Object importance"](https://catboost.ai/docs/en/concepts/ostr).
7. CatBoost, ["Feature importance"](https://catboost.ai/docs/en/concepts/fstr).
8. I. Covert, S. Lundberg, S.-I. Lee, ["Understanding Global Feature Contributions With Additive Importance Measures"](https://arxiv.org/abs/2004.00668), NeurIPS, 2020.
9. CatBoost, ["Feature interaction"](https://catboost.ai/docs/en/concepts/feature-interaction).
10. CatBoost, [`calc_feature_statistics`](https://catboost.ai/docs/en/concepts/python-reference_catboostclassifier_calc_feature_statistics).
11. S. M. Lundberg, G. G. Erion, S.-I. Lee, ["Consistent Individualized Feature Attribution for Tree Ensembles"](https://arxiv.org/abs/1802.03888), 2018.
12. H. Chen, J. D. Janizek, S. Lundberg, S.-I. Lee, ["True to the Model or True to the Data?"](https://arxiv.org/abs/2006.16234), 2020.
13. S. M. Lundberg and others, ["Explainable AI for Trees: From Local Explanations to Global Understanding"](https://arxiv.org/abs/1905.04610), 2019, the section on Independent Tree SHAP.
14. A. Malinin, L. Prokhorenkova, A. Ustimenko, ["Uncertainty in Gradient Boosting via Ensembles"](https://arxiv.org/abs/2006.10562), ICLR, 2021.
15. B. Sharchilev, Y. Ustinovsky, P. Serdyukov, M. de Rijke, ["Finding Influential Training Samples for Gradient Boosted Decision Trees"](https://arxiv.org/abs/1802.06640), ICML, 2018.
16. CatBoost, ["Transforming categorical features to numerical features"](https://catboost.ai/docs/en/concepts/algorithm-main-stages_cat-to-numberic).
17. CatBoost, ["Common parameters"](https://catboost.ai/docs/en/references/training-parameters/common).
18. CatBoost, ["Missing values processing"](https://catboost.ai/docs/en/concepts/algorithm-missing-values-processing).
19. CatBoost, [Issue 2272](https://github.com/catboost/catboost/issues/2272), "Adding categorical features seems to not maintain monotonic constraints", open in December 2026.
20. CatBoost, [Issue 2849](https://github.com/catboost/catboost/issues/2849), "Kernel crash when computing SHAP values using grow_policy=Depthwise and providing reference_data", open in December 2026.
21. CatBoost, [Issue 865](https://github.com/catboost/catboost/issues/865), "Optimization of memory usage and speed of get_object_importance method", open in December 2026.
